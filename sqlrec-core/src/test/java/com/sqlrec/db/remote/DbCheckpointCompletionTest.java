package com.sqlrec.db.remote;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.entity.Checkpoint;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.*;

class DbCheckpointCompletionTest {
    @Test
    void completionIsCommittedAndDoesNotChangeOtherCheckpointFields() throws Exception {
        try (Fixture f = new Fixture()) {
            Checkpoint expected = f.db.getCheckpoint("rank", "v1");
            assertTrue(f.db.completeCheckpoint(expected, Consts.CHECKPOINT_STATUS_SUCCEEDED));
            Checkpoint saved = f.db.getCheckpoint("rank", "v1");
            assertEquals(Consts.CHECKPOINT_STATUS_SUCCEEDED, saved.getStatus());
            assertEquals("old-yaml", saved.getYaml());
            assertEquals("model-ddl", saved.getModelDdl());
            assertTrue(saved.getUpdatedAt() > 1);
            assertFalse(f.db.completeCheckpoint(saved, Consts.CHECKPOINT_STATUS_FAILED));
        }
    }

    @Test
    void aDeletedCheckpointIsNeverReinserted() throws Exception {
        try (Fixture f = new Fixture()) {
            Checkpoint expected = f.db.getCheckpoint("rank", "v1");
            f.execute("DELETE FROM checkpoint");
            assertFalse(f.db.completeCheckpoint(expected, Consts.CHECKPOINT_STATUS_SUCCEEDED));
            assertNull(f.db.getCheckpoint("rank", "v1"));
        }
    }

    @Test
    void changedVersionOrYamlPreventsOldCompletion() throws Exception {
        for (String change : new String[]{"updated_at = 2", "yaml = 'new-yaml'"}) {
            try (Fixture f = new Fixture()) {
                Checkpoint expected = f.db.getCheckpoint("rank", "v1");
                f.execute("UPDATE checkpoint SET " + change);
                assertFalse(f.db.completeCheckpoint(expected, Consts.CHECKPOINT_STATUS_SUCCEEDED));
                assertEquals(Consts.CHECKPOINT_STATUS_CREATED, f.db.getCheckpoint("rank", "v1").getStatus());
            }
        }
    }

    @Test
    void nullYamlCanStillBeMarkedFailed() throws Exception {
        try (Fixture f = new Fixture()) {
            f.execute("UPDATE checkpoint SET yaml = NULL");
            assertTrue(f.db.completeCheckpoint(f.db.getCheckpoint("rank", "v1"), Consts.CHECKPOINT_STATUS_FAILED));
            assertEquals(Consts.CHECKPOINT_STATUS_FAILED, f.db.getCheckpoint("rank", "v1").getStatus());
        }
    }

    @Test
    void checkpointPaginationAcceptsOffsetsBeyondIntegerRange() throws Exception {
        try (Fixture f = new Fixture()) {
            assertEquals("v1", f.db.getCheckpointListByModelNamePaged("rank", 1, 100).getFirst().getCheckpointName());
            assertTrue(f.db.getCheckpointListByModelNamePaged("rank", 30_000_001, 100).isEmpty());
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final DbStoreTestDatabase database;
        final MetadataAccess db;

        Fixture() throws SQLException {
            database = new DbStoreTestDatabase();
            try {
                execute("CREATE TABLE checkpoint (model_name VARCHAR, checkpoint_name VARCHAR, "
                        + "model_ddl VARCHAR, yaml VARCHAR, status VARCHAR, created_at BIGINT, updated_at BIGINT, "
                        + "PRIMARY KEY (model_name, checkpoint_name))");
                execute("INSERT INTO checkpoint VALUES ('rank', 'v1', 'model-ddl', 'old-yaml', 'created', 1, 1)");
            } catch (SQLException failure) {
                database.close();
                throw failure;
            }
            db = new MetadataAccess(null, database.store, null);
        }

        @Override public void close() throws SQLException { database.close(); }

        void execute(String sql) throws SQLException {
            database.execute(sql);
        }
    }
}
