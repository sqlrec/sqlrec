package com.sqlrec.db.local;

import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.entity.SqlFunction;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import org.apache.calcite.sql.SqlNode;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * InMemoryStoreAccess normalizes names when initialized from DDL nodes (the
 * file-based metadata mode), so mixed-case DDL still produces lower-case keys.
 */
class InMemoryStoreAccessInitTest {

    @Test
    void checkpointPagesUseTheSameBoundsAsDatabaseStorage() {
        var access = new InMemoryStoreAccess(List.of(), List.of(), List.of());
        var older = checkpoint("rank", "v1", 10);
        var newer = checkpoint("rank", "v2", 20);
        access.insertCheckpoint(older);
        access.insertCheckpoint(newer);

        assertEquals(List.of(newer), access.getCheckpointListByModelNamePaged("rank", 0, 0));
        assertEquals(List.of(newer, older), access.getCheckpointListByModelNamePaged("rank", -1, 10));
        assertEquals(List.of(older), access.getCheckpointListByModelNamePaged("rank", 2, 1));
        assertEquals(List.of(), access.getCheckpointListByModelNamePaged("rank", 30_000_001, 100));
    }

    @Test
    void checkpointOperationsIgnoreMissingAndUnrelatedModelNames() {
        var access = new InMemoryStoreAccess(List.of(), List.of(), List.of());
        var rank = checkpoint("rank", "v1", 10);
        var orphan = checkpoint(null, "v2", 20);
        access.insertCheckpoint(rank);
        access.insertCheckpoint(orphan);
        access.insertCheckpoint(checkpoint("other", "v1", 30));

        assertEquals(List.of(rank), access.getCheckpointListByModelName("rank"));
        assertEquals(1, access.getCheckpointCountByModelName("rank"));
        assertEquals(List.of(rank), access.getCheckpointListByModelNamePaged("rank", 1, 10));
        access.deleteCheckpointByModelName("rank");
        assertEquals(0, access.getCheckpointCountByModelName("rank"));
        assertEquals(1, access.getCheckpointCountByModelName("other"));
        assertEquals(orphan, access.getCheckpoint(null, "v2"));
    }

    private static Checkpoint checkpoint(String model, String name, long createdAt) {
        var checkpoint = new Checkpoint();
        checkpoint.setModelName(model);
        checkpoint.setCheckpointName(name);
        checkpoint.setCreatedAt(createdAt);
        return checkpoint;
    }

    @Test
    void loadedFunctionsAndApisSupportInternalCrudAndRejectDuplicateInserts() throws Exception {
        var access = new InMemoryStoreAccess(
                Collections.singletonList(Collections.singletonList(SqlRecSqlParser.parse("CREATE SQL FUNCTION f"))),
                Collections.singletonList(SqlRecSqlParser.parse("CREATE API a WITH f")),
                Collections.emptyList());
        assertNotNull(access.getSqlFunction("f"));
        assertNotNull(access.getSqlApi("a"));
        var replacement = new SqlFunction();
        replacement.setName("f");
        replacement.setSqlList("[\"RETURN SELECT 2 AS id\"]");
        assertThrows(RuntimeException.class, () -> access.insertSqlFunction(replacement));
        access.upsertSqlFunction(replacement);
        assertEquals(replacement.getSqlList(), access.getSqlFunction("f").getSqlList());
        var api = new SqlApi();
        api.setName("a");
        api.setFunctionName("f");
        assertThrows(RuntimeException.class, () -> access.insertSqlApi(api));
        access.upsertSqlApi(api);
        assertEquals("f", access.getSqlApi("a").getFunctionName());
        var newApi = new SqlApi();
        newApi.setName("new_api");
        newApi.setFunctionName("new_function");
        access.insertSqlApi(newApi);
        var newFunction = new SqlFunction();
        newFunction.setName("new_function");
        access.insertSqlFunction(newFunction);
        access.deleteSqlApi("a");
        access.deleteSqlFunction("f");
        org.junit.jupiter.api.Assertions.assertNull(access.getSqlApi("a"));
        org.junit.jupiter.api.Assertions.assertNull(access.getSqlFunction("f"));
        assertNotNull(access.getSqlApi("new_api"));
        assertNotNull(access.getSqlFunction("new_function"));
    }

    @Test
    void initNormalizesNamesFromDdlNodes() throws Exception {
        SqlNode functionNode = SqlRecSqlParser.parse("create sql function MyFunc");
        SqlNode apiNode = SqlRecSqlParser.parse("create api MyApi with MyFunc");
        SqlNode modelNode = SqlRecSqlParser.parse("create model MyModel (uid int)");

        InMemoryStoreAccess access = new InMemoryStoreAccess(
                Collections.singletonList(Collections.singletonList(functionNode)),
                Collections.singletonList(apiNode),
                Collections.singletonList(modelNode));

        SqlFunction sqlFunction = access.getSqlFunctionList().get(0);
        assertEquals("myfunc", sqlFunction.getName());
        assertNotNull(access.getSqlFunction("myfunc"));

        SqlApi sqlApi = access.getSqlApiList().get(0);
        assertEquals("myapi", sqlApi.getName());
        assertEquals("myfunc", sqlApi.getFunctionName());
        assertEquals(1, access.getSqlApiListByFunctionName("myfunc").size());

        Model model = access.getModelList().get(0);
        assertEquals("mymodel", model.getName());
    }
}
