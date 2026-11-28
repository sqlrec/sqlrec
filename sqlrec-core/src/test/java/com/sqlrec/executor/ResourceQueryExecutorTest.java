package com.sqlrec.executor;

import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.HdfsAccess;
import com.sqlrec.db.StoreAccess;
import com.sqlrec.db.local.InMemoryStoreAccess;
import com.sqlrec.db.local.SqlFileSchemaAccess;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.entity.SqlFunction;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ResourceQueryExecutorTest {
    @Test
    void metadataQueriesUseCatalogExceptForUnqualifiedSessionTables() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        var catalogResult = SqlProcessResult.msg("catalog result", "msg");
        when(metadata.executeMetadataQuery(any(), eq("review"))).thenReturn(catalogResult);
        CalciteSchema root = CalciteSchema.createRootSchema(false);
        CacheTable cached = new CacheTable("items", null, DataTypeUtils.getStringTypeField("cached_column"));
        cached.setCreateSql("CACHE TABLE items AS SELECT 'cached' AS cached_column");
        root.add("items", cached);
        ResourceQueryExecutor executor = new ResourceQueryExecutor(metadata, root);
        try (var config = mockStatic(SqlRecConfigs.class)) {
            config.when(SqlRecConfigs::isFileSystemMetadata).thenReturn(false);
            assertEquals(List.of("cached_column"), names(executor.execute(
                    CompileManager.parseSql("DESCRIBE items"), "review")));
            assertEquals(List.of(cached.getCreateSql()), names(executor.execute(
                    CompileManager.parseSql("SHOW CREATE TABLE items"), "review")));
            verifyNoInteractions(metadata);
            for (String sql : List.of("DESCRIBE review.items", "SHOW CREATE TABLE hive.review.items",
                    "DESCRIBE durable", "SHOW CREATE TABLE durable", "SHOW FUNCTIONS")) {
                assertSame(catalogResult, executor.execute(CompileManager.parseSql(sql), "review"), sql);
            }
        }
    }

    @Test
    void fileMetadataQueriesUseDefinitionsAndQualifiedNamesBypassCacheTables() throws Exception {
        var files = new SqlFileSchemaAccess(List.of(CompileManager.parseSql(
                "CREATE TABLE hive.review.items (stored_column STRING) WITH ('connector'='not_installed')")), List.of());
        MetadataAccess metadata = new MetadataAccess(files, mock(StoreAccess.class), mock(HdfsAccess.class));
        CalciteSchema root = CalciteSchema.createRootSchema(false);
        CacheTable cached = new CacheTable("items", null, DataTypeUtils.getStringTypeField("cached_column"));
        cached.setCreateSql("CACHE TABLE items AS SELECT 'cached' AS cached_column");
        root.add("items", cached);
        ResourceQueryExecutor executor = new ResourceQueryExecutor(metadata, root);
        try (var config = mockStatic(SqlRecConfigs.class)) {
            config.when(SqlRecConfigs::isFileSystemMetadata).thenReturn(true);
            assertEquals(List.of("cached_column"), names(executor.execute(
                    CompileManager.parseSql("DESCRIBE items"), "review")));
            assertEquals(List.of(cached.getCreateSql()), names(executor.execute(
                    CompileManager.parseSql("SHOW CREATE TABLE items"), "review")));
            for (String name : List.of("review.items", "hive.REVIEW.ITEMS")) {
                var described = executor.execute(CompileManager.parseSql("DESCRIBE " + name), "default");
                assertEquals(List.of("stored_column"), names(described));
                assertEquals(6, described.getFields().size());
                String ddl = (String) names(executor.execute(CompileManager.parseSql("SHOW CREATE TABLE " + name), "default")).get(0);
                assertTrue(ddl.contains("not_installed"));
            }
            assertFalse(names(executor.execute(CompileManager.parseSql("SHOW FUNCTIONS"), "review")).isEmpty());
            assertThrows(Exception.class, () -> executor.execute(CompileManager.parseSql("DESCRIBE missing"), "review"));
            assertThrows(UnsupportedOperationException.class, () -> executor.execute(
                    CompileManager.parseSql("DESCRIBE other.review.items"), "review"));
        }
    }

    @Test
    void showTablesFiltersLikeAndNotLikeUsingFlinkSemantics() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        when(metadata.getDatabases()).thenReturn(List.of("review"));
        when(metadata.getTables("review")).thenReturn(List.of(table("items_b"), table("other"), table("items_a")));
        CalciteSchema root = CalciteSchema.createRootSchema(false);
        // Listing persistent tables must also work before the session knows this database.
        ResourceQueryExecutor executor = new ResourceQueryExecutor(metadata, root);
        assertEquals(List.of("items_a", "items_b"), names(executor.execute(
                CompileManager.parseSql("SHOW TABLES IN hive.REVIEW LIKE 'items_%'"), "default")));
        assertEquals(List.of("other"), names(executor.execute(
                CompileManager.parseSql("SHOW TABLES IN review NOT LIKE 'items_%'"), "default")));
        assertTrue(names(executor.execute(
                CompileManager.parseSql("SHOW TABLES IN review LIKE 'ITEMS_%'"), "default")).isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> executor.execute(
                CompileManager.parseSql("SHOW TABLES IN other.review"), "default"));
        assertThrows(RuntimeException.class, () -> executor.execute(
                CompileManager.parseSql("SHOW TABLES IN missing"), "default"));
    }

    @Test
    void listsAndDescribesPersistedSqlFunctionsAndApis() throws Exception {
        var metadata = inMemoryMetadata();
        metadata.insertSqlFunction(SqlFunction.create("Rank", List.of("CREATE SQL FUNCTION `rank`", "RETURN")));
        metadata.insertSqlApi(SqlApi.create("Predict", "Rank"));
        var executor = new ResourceQueryExecutor(metadata, CalciteSchema.createRootSchema(false));

        assertEquals(List.of("rank"), names(execute(executor, "SHOW SQL FUNCTIONS")));
        assertEquals(List.of("predict"), names(execute(executor, "SHOW APIS")));
        assertEquals(List.of("CREATE SQL FUNCTION `rank`;\n\nRETURN;"),
                names(execute(executor, "DESCRIBE SQL FUNCTION `RANK`")));
        assertEquals(List.of("create api predict with rank"), names(execute(executor, "DESCRIBE API PREDICT")));

        metadata.deleteSqlApi("predict");
        assertEquals("api not exists: predict",
                assertThrows(RuntimeException.class, () -> execute(executor, "DESCRIBE API predict")).getMessage());
        assertEquals("sql function not exists: missing",
                assertThrows(RuntimeException.class, () -> execute(executor, "DESCRIBE SQL FUNCTION missing")).getMessage());
    }

    @Test
    void describesSavedModelAndCheckpointDefinitionsIndependently() throws Exception {
        String options = " WITH ('model'='external', 'output_columns'='score:DOUBLE')";
        String modelDdl = "CREATE MODEL `rank` (user_id BIGINT)" + options;
        String checkpointModelDdl = "CREATE MODEL `rank` (item_id BIGINT)" + options;
        String trainingDdl = "TRAIN MODEL `rank` CHECKPOINT = 'v1'";
        var checkpoint = new Checkpoint();
        checkpoint.setModelName("rank");
        checkpoint.setCheckpointName("v1");
        checkpoint.setModelDdl(checkpointModelDdl);
        checkpoint.setDdl(trainingDdl);
        checkpoint.setCheckpointType("train");
        checkpoint.setStatus("succeeded");

        var metadata = inMemoryMetadata();
        metadata.insertModel(Model.create("rank", modelDdl));
        metadata.insertCheckpoint(checkpoint);
        var executor = new ResourceQueryExecutor(metadata, CalciteSchema.createRootSchema(false));

        assertEquals(List.of("rank"), names(execute(executor, "SHOW MODELS")));
        assertEquals(List.of("v1"), names(execute(executor, "SHOW CHECKPOINTS `RANK`")));
        assertEquals(List.of(modelDdl), names(execute(executor, "DESCRIBE MODEL `RANK`")));
        assertEquals(List.of(trainingDdl), names(execute(executor, "DESCRIBE MODEL `RANK` CHECKPOINT = 'V1'")));

        var current = execute(executor, "DESCRIBE FORMATTED MODEL `rank`");
        assertEquals(List.of("col_name", "data_type"), current.getFields().stream().map(field -> field.getName()).toList());
        assertTrue(rows(current).contains(List.of("user_id", "BIGINT")));
        var saved = rows(execute(executor, "DESCRIBE FORMATTED MODEL `rank` CHECKPOINT = 'v1'"));
        assertTrue(saved.contains(List.of("item_id", "BIGINT")));
        assertFalse(saved.contains(List.of("user_id", "BIGINT")));
        assertTrue(saved.contains(List.of("Checkpoint Name:", "v1")));
        assertTrue(saved.contains(List.of("Status:", "succeeded")));

        assertEquals("checkpoint not exists: missing for model rank", assertThrows(RuntimeException.class,
                () -> execute(executor, "DESCRIBE MODEL `rank` CHECKPOINT = 'missing'")).getMessage());
        assertEquals("model not exists: missing", assertThrows(RuntimeException.class,
                () -> execute(executor, "DESCRIBE MODEL missing")).getMessage());
    }

    @Test
    void describesServiceUsingItsSavedModelDefinition() throws Exception {
        var service = new Service();
        service.setName("rank-endpoint");
        service.setModelName("rank");
        service.setCheckpointName("v1");
        service.setUrl("http://rank-endpoint:8080");
        service.setDdl("CREATE SERVICE `rank-endpoint` ON MODEL `rank` CHECKPOINT = 'v1'");
        service.setModelDdl("CREATE MODEL `rank` (item_id BIGINT) "
                + "WITH ('model'='external', 'output_columns'='score:DOUBLE')");
        var metadata = inMemoryMetadata();
        metadata.insertService(service);
        var executor = new ResourceQueryExecutor(metadata, CalciteSchema.createRootSchema(false));

        assertEquals(List.of("rank-endpoint"), names(execute(executor, "SHOW SERVICES")));
        assertEquals(List.of(service.getDdl()), names(execute(executor, "DESCRIBE SERVICE `rank-endpoint`")));

        var details = rows(execute(executor, "DESCRIBE FORMATTED SERVICE `rank-endpoint`"));
        assertTrue(details.contains(List.of("Model Name:", "rank")));
        assertTrue(details.contains(List.of("Checkpoint Name:", "v1")));
        assertTrue(details.contains(List.of("URL:", "http://rank-endpoint:8080")));
        assertTrue(details.contains(List.of("item_id", "BIGINT")));
        assertTrue(details.contains(List.of("score", "DOUBLE")));
        assertEquals("service not exists: missing", assertThrows(RuntimeException.class,
                () -> execute(executor, "DESCRIBE SERVICE missing")).getMessage());
    }

    private static MetadataAccess inMemoryMetadata() {
        return new MetadataAccess(null, new InMemoryStoreAccess(List.of(), List.of(), List.of()), null);
    }

    private static SqlProcessResult execute(ResourceQueryExecutor executor, String sql) throws Exception {
        return executor.execute(CompileManager.parseSql(sql), "default");
    }

    private static List<List<Object>> rows(SqlProcessResult result) {
        return result.getEnumerable().select(row -> List.of(row[0], row[1])).toList();
    }

    private static List<Object> names(SqlProcessResult result) {
        return result.getEnumerable().select(row -> row[0]).toList();
    }

    private static Table table(String name) {
        Table table = new Table();
        table.setTableName(name);
        return table;
    }
}
