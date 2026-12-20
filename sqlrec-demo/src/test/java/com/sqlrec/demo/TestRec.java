package com.sqlrec.demo;

import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.DataCheckUtils;
import com.sqlrec.executor.SqlExecutor;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
public class TestRec {
    private static String previousSchemaDir;

    @BeforeAll
    static void setUp() throws URISyntaxException {
        previousSchemaDir = SqlRecConfigs.SQL_SCHEMA_DIR.getDefaultValue();
        String moduleDir = Paths.get(TestDemoUdf.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI()).getParent().getParent().toString();
        SqlRecConfigs.SQL_SCHEMA_DIR.setDefaultValue(
                Paths.get(moduleDir, "src", "main", "sql").toString()
        );
    }

    @AfterAll
    static void restoreSchemaDir() {
        SqlRecConfigs.SQL_SCHEMA_DIR.setDefaultValue(previousSchemaDir);
    }

    @Test
    void testRec() throws Exception {
        SqlExecutor sqlExecutor = new SqlExecutor();

        sqlExecutor.executeSql("set 'rank_fun'='rank_fun_simple'");

        DataCheckUtils.check(
                sqlExecutor.executeSql("cache table t1 as select cast(1 as bigint) as user_id"),
                Arrays.<Object[]>asList(new Object[]{"t1", 1L})
        );

        CacheTable result = sqlExecutor.executeSql("call main_rec(t1)");
        assertEquals(List.of("user_id", "movie_id", "item_name", "rec_reason", "req_time", "req_id"),
                result.getDataFields().stream().map(field -> field.getName()).toList());
        List<Object[]> rows = result.scan(null).toList();
        assertFalse(rows.isEmpty(), "The seeded MovieLens user must receive recommendations");
        assertEquals(6, rows.getFirst().length);
        Object requestTime = rows.getFirst()[4];
        Object requestId = rows.getFirst()[5];
        assertTrue(requestTime instanceof Number time && time.longValue() > 0);
        assertDoesNotThrow(() -> UUID.fromString((String) requestId));
        for (Object[] row : rows) {
            assertEquals(6, row.length);
            assertEquals(1L, row[0]);
            assertTrue(row[1] instanceof Number movieId && movieId.longValue() > 0);
            assertTrue(row[2] instanceof String title && !title.isBlank());
            assertTrue(row[3] instanceof String reason && !reason.isBlank());
            assertEquals(requestTime, row[4]);
            assertEquals(requestId, row[5]);
        }
    }
}
