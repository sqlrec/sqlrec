package com.sqlrec.executor;

import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.db.HdfsAccess;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.db.local.InMemoryStoreAccess;
import com.sqlrec.db.remote.FlinkHiveDdlAdapter;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.k8s.K8sManager;
import com.sqlrec.schema.CacheManager;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.schema.JavaFunctionUtils;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.utils.TableFactoryUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.flink.sql.parser.ddl.SqlDropTable;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SqlExecutorLocalMetadataTest {
    @BeforeEach
    void setUp() {
        CalciteSchemaFactory.setGlobalSchema(CalciteSchema.createRootSchema(false));
    }

    @AfterEach
    void tearDown() {
        CalciteSchemaFactory.setGlobalSchema(null);
    }

    @Test
    void rejectsStandaloneReturnsBeforeResolvingAnyFunction() {
        var executor = new SqlExecutor();
        try (var functions = mockStatic(JavaFunctionUtils.class)) {
            for (String sql : List.of("RETURN CALL side_effect()",
                    "IF (SELECT FALSE) THEN (RETURN CALL side_effect())",
                    "IF TIMEIN (SELECT 100) THEN (RETURN CALL side_effect()) ELSE (RETURN SELECT 1)")) {
                var error = assertThrows(IllegalArgumentException.class, () -> executor.executeSqlAsync(sql));
                assertTrue(error.getMessage().contains("inside a SQL function"), sql);
            }
            functions.verifyNoInteractions();
        }
    }

    @Test
    void fileDdlFlagDoesNotChangeRemoteDdlRouting() throws Exception {
        String previousDirectory = SqlRecConfigs.SQL_SCHEMA_DIR.getDefaultValue();
        boolean previousFlag = SqlRecConfigs.SQL_SCHEMA_DDL_ENABLED.getDefaultValue();
        MetadataAccess metadata = mock(MetadataAccess.class);
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            SqlRecConfigs.SQL_SCHEMA_DIR.setDefaultValue("");
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            for (boolean enabled : new boolean[]{false, true}) {
                SqlRecConfigs.SQL_SCHEMA_DDL_ENABLED.setDefaultValue(enabled);
                assertNotNull(new SqlExecutor().executeSqlAsync("CREATE TABLE t (id INT)"));
            }
            verify(metadata, times(2)).executeMetadataDdl(any(SqlNode.class), eq("default"));
            verify(metadata, never()).getDatabases();
            caches.verify(CacheManager::invalidateMetadata, times(2));
        } finally {
            SqlRecConfigs.SQL_SCHEMA_DIR.setDefaultValue(previousDirectory);
            SqlRecConfigs.SQL_SCHEMA_DDL_ENABLED.setDefaultValue(previousFlag);
        }
    }

    @Test
    void invalidatesCachesAfterSuccessfulMetadataDdl() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            var result = new SqlExecutor().executeSqlAsync("DROP TABLE t");
            assertEquals("metadata DDL completed", result.getEnumerable().toList().get(0)[0]);
            verify(metadata).executeMetadataDdl(isA(SqlDropTable.class), eq("default"));
            caches.verify(CacheManager::invalidateMetadata);
        }
    }

    @Test
    void dropCheckpointLoadsMetadataOnceAndHonorsIfExists() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        Checkpoint checkpoint = new Checkpoint();
        checkpoint.setModelName("model_a");
        checkpoint.setCheckpointName("v1");
        checkpoint.setModelDdl("CREATE MODEL model_a (x FLOAT) WITH ('MODEL_PATH'='/models/model_a')");
        checkpoint.setStatus(Consts.CHECKPOINT_STATUS_SUCCEEDED);
        when(metadata.getCheckpoint("model_a", "v1")).thenReturn(checkpoint);

        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            var executor = new SqlExecutor();

            var deleted = executor.executeSqlAsync("ALTER MODEL model_a DROP CHECKPOINT = 'v1'");
            assertEquals("drop checkpoint success", deleted.getEnumerable().single()[0]);
            var absent = executor.executeSqlAsync("ALTER MODEL model_a DROP IF EXISTS CHECKPOINT = 'v2'");
            assertEquals("drop checkpoint success", absent.getEnumerable().single()[0]);
            var error = assertThrows(RuntimeException.class,
                    () -> executor.executeSqlAsync("ALTER MODEL model_a DROP CHECKPOINT = 'v3'"));
            assertEquals("checkpoint not exists: v3 for model model_a", error.getMessage());

            verify(metadata).getCheckpoint("model_a", "v1");
            verify(metadata).getCheckpoint("model_a", "v2");
            verify(metadata).getCheckpoint("model_a", "v3");
            verify(metadata).hdfsDeletePath("/models/model_a/v1");
            verify(metadata).deleteCheckpoint("model_a", "v1");
            verify(metadata, times(1)).deleteCheckpoint(anyString(), anyString());
            caches.verify(CacheManager::invalidateAll, times(2));
        }
    }

    @Test
    void sqlServiceLifecyclePreventsDeletingItsReferencedModel() throws Exception {
        HdfsAccess hdfs = mock(HdfsAccess.class);
        var store = new InMemoryStoreAccess(List.of(), List.of(), List.of());
        var metadata = new MetadataAccess(null, store, hdfs);
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var configs = mockStatic(SqlRecConfigs.class, CALLS_REAL_METHODS)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            configs.when(SqlRecConfigs::isFileSystemMetadata).thenReturn(false);
            var executor = new SqlExecutor();
            executor.executeSql("CREATE MODEL ranking (user_id BIGINT) "
                    + "WITH ('model'='external', 'output_columns'='score:DOUBLE', 'MODEL_PATH'='/models/ranking')");

            var operation = executor.executeSqlAsync("CREATE SERVICE `rank-endpoint` ON MODEL ranking "
                    + "WITH ('url'='http://rank-endpoint:8080')");
            assertEquals("create service success", operation.getEnumerable().single()[0]);
            operation.awaitCompletion(0);
            assertEquals("http://rank-endpoint:8080", metadata.getService("rank-endpoint").getUrl());

            for (String sql : List.of("DROP MODEL ranking", "DROP MODEL IF EXISTS ranking")) {
                var blocked = assertThrows(IllegalArgumentException.class, () -> executor.executeSql(sql));
                assertTrue(blocked.getMessage().contains("rank-endpoint"));
            }
            verify(hdfs, never()).deletePath(anyString());

            for (int attempt = 0; attempt < 2; attempt++) {
                executor.executeSql("DROP SERVICE IF EXISTS `rank-endpoint`");
                executor.executeSql("DROP MODEL IF EXISTS ranking");
            }
            assertNull(metadata.getService("rank-endpoint"));
            assertNull(metadata.getModel("ranking"));
            verify(hdfs).deletePath("/models/ranking");
        }
    }

    @Test
    void dropMissingModelOrServiceHonorsIfExistsWithoutInvalidatingCaches() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var configs = mockStatic(SqlRecConfigs.class, CALLS_REAL_METHODS);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            configs.when(SqlRecConfigs::isFileSystemMetadata).thenReturn(false);
            var executor = new SqlExecutor();

            var model = executor.executeSqlAsync("DROP MODEL IF EXISTS missing_model");
            var service = executor.executeSqlAsync("DROP SERVICE IF EXISTS missing_service");
            assertEquals("drop model success", model.getEnumerable().single()[0]);
            assertEquals("drop service success", service.getEnumerable().single()[0]);
            assertEquals("model not exists: missing_model", assertThrows(IllegalArgumentException.class,
                    () -> executor.executeSqlAsync("DROP MODEL missing_model")).getMessage());
            assertEquals("service not exists: missing_service", assertThrows(IllegalArgumentException.class,
                    () -> executor.executeSqlAsync("DROP SERVICE missing_service")).getMessage());

            verify(metadata, times(2)).getModel("missing_model");
            verify(metadata, times(2)).getService("missing_service");
            verifyNoMoreInteractions(metadata);
            caches.verifyNoInteractions();
        }
    }

    @Test
    void dropIfExistsPropagatesModelAndServiceCleanupFailures() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        when(metadata.getModel("model_a")).thenReturn(Model.create("model_a",
                "CREATE MODEL model_a (x FLOAT) WITH ('MODEL_PATH'='/models/model_a')"));
        var service = new Service();
        service.setYaml("service deployment");
        when(metadata.getService("service_a")).thenReturn(service);
        var storageFailure = new IllegalStateException("storage unavailable");
        var deploymentFailure = new IllegalStateException("Kubernetes unavailable");
        doThrow(storageFailure).when(metadata).hdfsDeletePath("/models/model_a");

        try (var factory = mockStatic(MetadataAccessFactory.class);
             var configs = mockStatic(SqlRecConfigs.class, CALLS_REAL_METHODS);
             var k8s = mockStatic(K8sManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            configs.when(SqlRecConfigs::isFileSystemMetadata).thenReturn(false);
            k8s.when(() -> K8sManager.deleteYaml(service.getYaml())).thenThrow(deploymentFailure);
            var executor = new SqlExecutor();

            assertSame(storageFailure, assertThrows(IllegalStateException.class,
                    () -> executor.executeSqlAsync("DROP MODEL IF EXISTS model_a")));
            assertSame(deploymentFailure, assertThrows(IllegalStateException.class,
                    () -> executor.executeSqlAsync("DROP SERVICE IF EXISTS service_a")));
            verify(metadata, never()).deleteModel(anyString());
            verify(metadata, never()).deleteService(anyString());
        }
    }

    @Test
    void validationFailureInvalidatesWithoutRetryingAndPreservesTheError() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        var failure = new IllegalArgumentException("table exists");
        doThrow(failure).when(metadata).executeMetadataDdl(any(SqlNode.class), eq("default"));
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            var executor = new SqlExecutor();
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                    () -> executor.executeSqlAsync("CREATE TABLE t (id INT)")));
            verify(metadata).executeMetadataDdl(any(SqlNode.class), eq("default"));
            caches.verify(CacheManager::invalidateMetadata);
            caches.verifyNoMoreInteractions();
        }
    }

    @Test
    void uncertainWriteOutcomeInvalidatesWithoutRetryingTheWrite() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        var cause = new TTransportException("response lost");
        var failure = new IllegalStateException("METADATA_WRITE_OUTCOME_UNKNOWN", cause);
        doThrow(failure).when(metadata).executeMetadataDdl(any(SqlNode.class), eq("default"));
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            var executor = new SqlExecutor();
            var actual = assertThrows(IllegalStateException.class, () -> executor.executeSqlAsync("DROP TABLE t"));
            assertSame(failure, actual);
            assertSame(cause, actual.getCause());
            verify(metadata).executeMetadataDdl(any(SqlNode.class), eq("default"));
            caches.verify(CacheManager::invalidateMetadata);
            caches.verifyNoMoreInteractions();
        }
    }

    @Test
    void remoteDdlFailuresPreserveUnchangedTableObjects() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        var definition = new org.apache.hadoop.hive.metastore.api.Table();
        definition.setDbName("default");
        definition.setTableName("preserved");
        when(metadata.getDatabases()).thenReturn(List.of("default"));
        when(metadata.getTables("default")).thenReturn(List.of(definition));
        var validation = new IllegalArgumentException("table exists");
        var uncertain = new IllegalStateException("METADATA_WRITE_OUTCOME_UNKNOWN",
                new TTransportException("response lost"));
        doThrow(validation, uncertain).when(metadata).executeMetadataDdl(any(SqlNode.class), eq("default"));
        var fields = List.of(DataTypeUtils.getRelDataTypeField("id", 0, "INT"));
        var original = new CacheTable("preserved", Linq4j.singletonEnumerable(new Object[]{42}), fields);
        var rebuilt = new CacheTable("preserved", Linq4j.emptyEnumerable(), fields);
        String previousDirectory = SqlRecConfigs.SQL_SCHEMA_DIR.getDefaultValue();
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var tables = mockStatic(TableFactoryUtils.class)) {
            SqlRecConfigs.SQL_SCHEMA_DIR.setDefaultValue("");
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            tables.when(() -> TableFactoryUtils.getTableFromHmsTable(definition)).thenReturn(original, rebuilt);
            CalciteSchemaFactory.setGlobalSchema(null);
            var executor = new SqlExecutor();
            assertEquals(42, executor.executeSql("SELECT * FROM preserved").scan(null).single()[0]);
            for (var failure : List.of(validation, uncertain)) {
                assertSame(failure, assertThrows(Exception.class,
                        () -> executor.executeSql("CREATE TABLE extra (id INT)")));
                var rows = executor.executeSql("SELECT * FROM preserved").scan(null).toList();
                assertEquals(1, rows.size());
                assertArrayEquals(new Object[]{42}, rows.get(0));
            }
            tables.verify(() -> TableFactoryUtils.getTableFromHmsTable(definition), times(1));
        } finally {
            SqlRecConfigs.SQL_SCHEMA_DIR.setDefaultValue(previousDirectory);
        }
    }

    @Test
    void metadataLookupFailurePreservesTheErrorWithoutInvalidatingCaches() {
        var failure = new IllegalStateException("metadata initialization failed");
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenThrow(failure);
            var executor = new SqlExecutor();
            assertSame(failure, assertThrows(IllegalStateException.class, () -> executor.executeSqlAsync("DROP TABLE t")));
            factory.verify(MetadataAccessFactory::getInstance);
            caches.verifyNoInteractions();
        }
    }

    @Test
    void routesPersistentDdlToMetadataWithTheSessionDatabase() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        when(metadata.getDatabases()).thenReturn(List.of("default", "review"));
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            var executor = new SqlExecutor();
            executor.executeSqlAsync("USE review");
            String[] statements = {
                    "CREATE DATABASE IF NOT EXISTS review_db",
                    "ALTER DATABASE review_db SET ('comment'='review')",
                    "DROP DATABASE IF EXISTS review_db CASCADE",
                    "CREATE TABLE t (id BIGINT, PRIMARY KEY (id) NOT ENFORCED) WITH ('connector'='redis')",
                    "CREATE TABLE copied LIKE t",
                    "ALTER TABLE t SET ('cache-ttl'='0')",
                    "DROP TABLE t",
                    "CREATE FUNCTION f AS 'example.ReviewUdf' LANGUAGE JAVA USING JAR 'file:///tmp/review.jar'",
                    "ALTER FUNCTION f AS 'example.ReviewUdfV2'",
                    "DROP FUNCTION f"
            };
            for (String sql : statements) {
                clearInvocations(metadata);
                assertNotNull(executor.executeSqlAsync(sql), sql);
                var node = ArgumentCaptor.forClass(SqlNode.class);
                verify(metadata).executeMetadataDdl(node.capture(), eq("review"));
                assertEquals(SqlRecSqlParser.parse(sql).toString(), node.getValue().toString(), sql);
                verifyNoMoreInteractions(metadata);
            }
            caches.verify(CacheManager::invalidateMetadata, times(statements.length));
        }
    }

    @Test
    void leavesJobDdlViewsAndTemporaryFunctionsForTheRemoteRoute() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            var executor = new SqlExecutor();
            for (String sql : new String[]{"CREATE TABLE t AS SELECT 1 AS id",
                    "CREATE OR REPLACE TABLE t AS SELECT 1 AS id",
                    "DROP TEMPORARY TABLE temp_t",
                    "CREATE TEMPORARY FUNCTION temp_f AS 'example.ReviewUdf'",
                    "ALTER TEMPORARY FUNCTION temp_f AS 'example.ReviewUdfV2'",
                    "DROP TEMPORARY FUNCTION temp_f",
                    "CREATE TEMPORARY SYSTEM FUNCTION system_f AS 'example.ReviewUdf'",
                    "CREATE VIEW v AS SELECT 1 AS id", "DROP VIEW v"}) {
                assertNull(executor.executeSqlAsync(sql), sql);
            }
            verifyNoInteractions(metadata);
            caches.verifyNoInteractions();
        }
    }

    @Test
    @SilenceLoggers(SqlExecutor.class)
    void functionCompilerRetainsOwnershipOfItsBody() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        try (var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            var executor = new SqlExecutor();
            assertNotNull(executor.executeSqlAsync("CREATE SQL FUNCTION review_function"));
            var error = assertThrows(Exception.class, () -> executor.executeSqlAsync("CREATE TABLE t (id INT)"));
            assertEquals("sql is not compilable", error.getMessage());
            verifyNoInteractions(metadata);
            caches.verifyNoInteractions();
        }
    }

    @Test
    void parseFailureAbandonsTheActiveFunctionDefinition() throws Exception {
        var executor = new SqlExecutor();
        executor.executeSqlAsync("CREATE SQL FUNCTION review_function");

        assertThrows(SqlParseException.class, () -> executor.executeSqlAsync("SELECT FROM"));
        executor.executeSqlAsync("SET 'mode' = 'normal'");

        assertEquals("normal", executor.getSessionSettings().get("mode"));
    }

    @Test
    void rejectsUnsupportedPersistentDdlLocallyWithoutGatewayFallback() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        try (var adapter = new FlinkHiveDdlAdapter();
             var factory = mockStatic(MetadataAccessFactory.class);
             var caches = mockStatic(CacheManager.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            doAnswer(call -> {
                adapter.executeDdl(call.getArgument(0, SqlNode.class), call.getArgument(1, String.class));
                return null;
            }).when(metadata).executeMetadataDdl(any(SqlNode.class), eq("default"));
            var executor = new SqlExecutor();
            String[] statements = {"CREATE TABLE t (id INT, extra AS id + 1)",
                    "ALTER TABLE t ADD extra AS id + 1", "ALTER TABLE t DROP WATERMARK",
                    "CREATE TABLE other.defaultdb.t (id INT)"};
            for (String sql : statements) {
                assertThrows(UnsupportedOperationException.class, () -> executor.executeSqlAsync(sql), sql);
            }
            verify(metadata, times(statements.length)).executeMetadataDdl(any(SqlNode.class), eq("default"));
            caches.verify(CacheManager::invalidateMetadata, times(statements.length));
            caches.verifyNoMoreInteractions();
        }
    }

    @Test
    void useValidatesDatabaseAgainstMetadataWithoutRequiringItInSessionSchema() throws Exception {
        MetadataAccess metadata = mock(MetadataAccess.class);
        when(metadata.getDatabases()).thenReturn(List.of("default", "review"));
        try (var factory = mockStatic(MetadataAccessFactory.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            SqlExecutor executor = new SqlExecutor();
            assertNotNull(executor.executeSqlAsync("USE REVIEW"));
            assertEquals("REVIEW", executor.getDefaultSchema());
            assertNotNull(executor.executeSqlAsync("USE hive.review"));
            assertEquals("review", executor.getDefaultSchema());
            var failure = assertThrows(IllegalArgumentException.class,
                    () -> executor.executeSqlAsync("USE missing_db"));
            assertEquals("database not exists: missing_db", failure.getMessage());
            assertEquals("review", executor.getDefaultSchema());
            assertThrows(IllegalArgumentException.class, () -> executor.executeSqlAsync("USE other.review"));
            assertEquals("review", executor.getDefaultSchema());
        }
    }

    @Test
    void rejectsCatalogSwitchingAndTemporaryTableCreation() {
        SqlExecutor executor = new SqlExecutor();
        for (String sql : new String[]{
                "USE CATALOG hive",
                "USE CATALOG other_catalog",
                "CREATE TEMPORARY TABLE tmp (id BIGINT) WITH ('connector' = 'datagen')",
                "CREATE TEMPORARY TABLE tmp AS SELECT 1 AS id",
                "CREATE TEMPORARY TABLE tmp LIKE source_table",
                "CREATE OR REPLACE TEMPORARY TABLE tmp AS SELECT 1 AS id"
        }) {
            assertThrows(UnsupportedOperationException.class, () -> executor.executeSqlAsync(sql), sql);
        }
        assertEquals("default", executor.getDefaultSchema());
    }

    @Test
    void setDoesNotSaveStatementTerminatorAsValue() throws Exception {
        SqlExecutor executor = new SqlExecutor();
        assertNotNull(executor.executeSqlAsync("SET parallelism.default=2;  "));
        assertEquals("2", executor.getSessionSettings().get("parallelism.default"));
        assertEquals("2", executor.getExecuteContext().getVariable("parallelism.default"));
        assertNotNull(executor.executeSqlAsync("SET 'custom.setting' = 'value;'"));
        assertEquals("value;", executor.getSessionSettings().get("custom.setting"));
    }

    @Test
    void parserCompatibilityCommandsKeepTheirExistingExecutionSemantics() throws Exception {
        SqlExecutor executor = new SqlExecutor();
        executor.executeSqlAsync("-- before\nSET\ttable.sql-dialect=default; -- after");
        assertEquals("default", executor.getSessionSettings().get("table.sql-dialect"));
        assertEquals("default", executor.getExecuteContext().getVariable("table.sql-dialect"));
        executor.executeSqlAsync("SET key='it''s a;b=c' -- comment");
        assertEquals("it's a;b=c", executor.getSessionSettings().get("key"));
        MetadataAccess metadata = mock(MetadataAccess.class);
        when(metadata.getDatabases()).thenReturn(List.of("default", "review"));
        try (var factory = mockStatic(MetadataAccessFactory.class)) {
            factory.when(MetadataAccessFactory::getInstance).thenReturn(metadata);
            executor.executeSqlAsync("USE review");
            assertEquals("review", executor.getDefaultSchema());
            executor.executeSqlAsync("/* before */ USE DEFAULT;");
            assertEquals("default", executor.getDefaultSchema());
        }
    }

    @Test
    void setPreservesLiteralValuesAndResetOnlyRemovesSavedOverrides() throws Exception {
        SqlExecutor executor = new SqlExecutor();
        executor.setExecuteParams(Map.of("request.param", "retained"));
        assertNotNull(executor.executeSqlAsync("SET 'custom.setting' = 'it''s quoted'"));
        assertEquals("it's quoted", executor.getSessionSettings().get("custom.setting"));
        assertEquals("it's quoted", executor.getExecuteContext().getVariable("custom.setting"));
        assertNull(executor.executeSqlAsync("SET"));
        assertNull(executor.executeSqlAsync("RESET 'custom.setting'"));
        assertTrue(executor.getSessionSettings().containsKey("custom.setting"));
        executor.resetSessionSettings("custom.setting");
        assertNull(executor.getExecuteContext().getVariable("custom.setting"));
        executor.executeSqlAsync("SET 'another.setting' = 'value'");
        executor.resetSessionSettings(null);
        assertTrue(executor.getSessionSettings().isEmpty());
        assertNull(executor.getExecuteContext().getVariable("another.setting"));
        assertEquals("retained", executor.getExecuteContext().getVariable("request.param"));
    }

    @Test
    void rejectsSqlFunctionDdlInLocalMetadataMode(@TempDir Path sqlDir) {
        String previous = SqlRecConfigs.SQL_SCHEMA_DIR.getDefaultValue();
        try {
            SqlRecConfigs.SQL_SCHEMA_DIR.setDefaultValue(sqlDir.toString());
            SqlExecutor executor = new SqlExecutor();

            assertThrows(UnsupportedOperationException.class,
                    () -> executor.executeSqlAsync("CREATE SQL FUNCTION test_function"));
            assertThrows(UnsupportedOperationException.class,
                    () -> executor.executeSqlAsync("CREATE OR REPLACE SQL FUNCTION test_function"));
        } finally {
            SqlRecConfigs.SQL_SCHEMA_DIR.setDefaultValue(previous);
        }
    }
}
