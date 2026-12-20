package com.sqlrec.flink.connectors.milvus;

import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.internal.utils.FlinkSchemaUtils;
import com.sqlrec.connectors.milvus.config.MilvusConfig;
import com.sqlrec.connectors.milvus.config.MilvusOptions;
import com.sqlrec.connectors.milvus.handler.MilvusHandler;
import io.milvus.v2.client.ConnectConfig;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.DropCollectionReq;
import io.milvus.v2.service.collection.request.HasCollectionReq;
import io.milvus.v2.service.vector.request.QueryReq;
import io.milvus.v2.service.vector.response.QueryResp;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MilvusFlinkSqlTest {
    private static final String INSERT = "INSERT INTO vectors "
            + "SELECT CAST(1 AS BIGINT), ARRAY[CAST(0.25 AS DOUBLE), CAST(0.5 AS DOUBLE)]";

    @Test
    void plannerBuildsTheMilvusSinkFromSqlDdl() {
        var environment = tableEnvironment();
        environment.executeSql(createTable(", 'collection'='rank_vectors', 'batch-size'='8'"));

        String plan = environment.explainSql(INSERT);

        assertTrue(plan.contains("\nSink(table=["), plan);
        assertTrue(plan.contains(".vectors]"), plan);
    }

    @Test
    void plannerRejectsMissingCollectionAndUnknownOptions() {
        var missing = tableEnvironment();
        missing.executeSql(createTable(""));
        var absentCollection = assertThrows(ValidationException.class, () -> missing.explainSql(INSERT));
        assertTrue(rootMessage(absentCollection).contains("collection"), absentCollection::toString);

        var unknown = tableEnvironment();
        unknown.executeSql(createTable(", 'collection'='rank_vectors', 'batch-siz'='8'"));
        var unsupported = assertThrows(ValidationException.class, () -> unknown.explainSql(INSERT));
        assertTrue(rootMessage(unsupported).contains("Unsupported options"), unsupported::toString);
        assertTrue(rootMessage(unsupported).contains("batch-siz"), unsupported::toString);
    }

    private static StreamTableEnvironment tableEnvironment() {
        return StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
    }

    private static String createTable(String options) {
        return "CREATE TEMPORARY TABLE vectors (id BIGINT, embedding ARRAY<DOUBLE>, "
                + "PRIMARY KEY (id) NOT ENFORCED) WITH ('connector'='milvus', "
                + "'url'='http://localhost:19530', 'database'='default', 'token'='test'" + options + ")";
    }

    private static String rootMessage(Throwable failure) {
        while (failure.getCause() != null) {
            failure = failure.getCause();
        }
        return failure.getMessage();
    }

    /**
     * Integration test for the Milvus Flink connector.
     *
     * Tests SQL-based INSERT (sink) operations against a live Milvus instance.
     * Uses MiniCluster for real Flink job execution.
     *
     * Milvus connector is sink-only in Flink, so tests read back the results of sink writes
     * through Milvus. Every test class run creates an isolated collection
     * so test rows can never pollute benchmark data.
     *
     * Requires a running Milvus at {@code http://<DEFAULT_TEST_IP>:30022}
     * Tagged "integration" to skip in regular builds.
     */
    @Nested
    @Tag("integration")
    @ExtendWith(MiniClusterExtension.class)
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class WithMilvus {
        private final String MILVUS_URL =
                "http://" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":30022";
        private static final String MILVUS_TOKEN = "root:Milvus";
        private static final String MILVUS_DB = "default";
        private static final int EMBEDDING_DIM = 64;
        private final String TEST_COLLECTION = "sqlrec_milvus_connector_test_"
                + UUID.randomUUID().toString().replace("-", "");

        private MilvusClientV2 collectionClient;

        @BeforeAll
        void createTestCollection() {
            collectionClient = new MilvusClientV2(ConnectConfig.builder()
                    .uri(MILVUS_URL)
                    .token(MILVUS_TOKEN)
                    .dbName(MILVUS_DB)
                    .build());

            CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder()
                    .enableDynamicField(false)
                    .fieldSchemaList(Arrays.asList(
                            CreateCollectionReq.FieldSchema.builder()
                                    .name("id")
                                    .dataType(DataType.Int64)
                                    .isPrimaryKey(true)
                                    .autoID(false)
                                    .build(),
                            CreateCollectionReq.FieldSchema.builder()
                                    .name("title")
                                    .dataType(DataType.VarChar)
                                    .maxLength(512)
                                    .build(),
                            CreateCollectionReq.FieldSchema.builder()
                                    .name("genres")
                                    .dataType(DataType.Array)
                                    .elementType(DataType.VarChar)
                                    .maxCapacity(64)
                                    .maxLength(256)
                                    .build(),
                            CreateCollectionReq.FieldSchema.builder()
                                    .name("embedding")
                                    .dataType(DataType.FloatVector)
                                    .dimension(EMBEDDING_DIM)
                                    .build()))
                    .build();
            IndexParam embeddingIndex = IndexParam.builder()
                    .fieldName("embedding")
                    .indexName("embedding")
                    .indexType(IndexParam.IndexType.AUTOINDEX)
                    .metricType(IndexParam.MetricType.COSINE)
                    .build();

            collectionClient.createCollection(CreateCollectionReq.builder()
                    .databaseName(MILVUS_DB)
                    .collectionName(TEST_COLLECTION)
                    .collectionSchema(schema)
                    .indexParams(Collections.singletonList(embeddingIndex))
                    .build());
        }

        @AfterAll
        void dropTestCollection() {
            if (collectionClient == null) {
                return;
            }
            try {
                if (collectionClient.hasCollection(HasCollectionReq.builder()
                        .collectionName(TEST_COLLECTION)
                        .build())) {
                    collectionClient.dropCollection(DropCollectionReq.builder()
                            .databaseName(MILVUS_DB)
                            .collectionName(TEST_COLLECTION)
                            .build());
                }
            } finally {
                collectionClient.close();
            }
        }

        private StreamTableEnvironment createTableEnv() {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(1);
            return StreamTableEnvironment.create(env);
        }

        private void createMilvusTable(StreamTableEnvironment tEnv, String tableName) {
            createMilvusTable(tEnv, tableName, 100);
        }

        private void createMilvusTable(StreamTableEnvironment tEnv, String tableName, int batchSize) {
            tEnv.executeSql(
                    "CREATE TABLE " + tableName + " (\n" +
                    "  id BIGINT,\n" +
                    "  title STRING,\n" +
                    "  genres ARRAY<STRING>,\n" +
                    "  embedding ARRAY<DOUBLE>,\n" +
                    "  PRIMARY KEY (id) NOT ENFORCED\n" +
                    ") WITH (\n" +
                    "  'connector' = 'milvus',\n" +
                    "  'url' = '" + MILVUS_URL + "',\n" +
                    "  'token' = '" + MILVUS_TOKEN + "',\n" +
                    "  'database' = '" + MILVUS_DB + "',\n" +
                    "  'collection' = '" + TEST_COLLECTION + "',\n" +
                    "  'batch-size' = '" + batchSize + "',\n" +
                    "  'flush-interval' = '5'\n" +
                    ")"
            );
        }

        /**
         * Generates a 64-dimensional embedding as a Flink SQL ARRAY literal.
         * Values are deterministic based on seed to produce valid embeddings.
         */
        private String generateEmbeddingLiteral(long seed) {
            StringBuilder sb = new StringBuilder("ARRAY[");
            for (int i = 0; i < EMBEDDING_DIM; i++) {
                if (i > 0) sb.append(", ");
                // Simple deterministic value in [0, 1)
                sb.append(String.format("%.4f", ((seed + i * 7) % 100) / 100.0));
            }
            sb.append("]");
            return sb.toString();
        }

        // ---- Sink: INSERT into Milvus ----

        @Test
        void testInsertIntoMilvus() throws Exception {
            StreamTableEnvironment tEnv = createTableEnv();
            createMilvusTable(tEnv, "milvus_items");

            long baseId = System.currentTimeMillis();

            TableResult insertResult = tEnv.executeSql(
                    "INSERT INTO milvus_items VALUES\n" +
                    "  (" + baseId + ", 'Movie A', ARRAY['action', 'comedy'], " + generateEmbeddingLiteral(baseId) + "),\n" +
                    "  (" + (baseId + 1) + ", 'Movie B', ARRAY['drama'], " + generateEmbeddingLiteral(baseId + 1) + "),\n" +
                    "  (" + (baseId + 2) + ", 'Movie C', ARRAY['action', 'horror'], " + generateEmbeddingLiteral(baseId + 2) + ")"
            );
            insertResult.await();
            assertStoredRows(tEnv, "milvus_items", Map.of(
                    baseId, "Movie A", baseId + 1, "Movie B", baseId + 2, "Movie C"));
        }

        // ---- Sink: Batch INSERT ----

        @Test
        void testBatchInsert() throws Exception {
            StreamTableEnvironment tEnv = createTableEnv();
            createMilvusTable(tEnv, "milvus_batch", 2);

            long baseId = System.currentTimeMillis();

            StringBuilder sb = new StringBuilder("INSERT INTO milvus_batch VALUES\n");
            Map<Long, String> titles = new HashMap<>();
            for (int i = 0; i < 5; i++) {
                if (i > 0) sb.append(",\n");
                titles.put(baseId + i, "Movie " + i);
                sb.append("  (").append(baseId + i)
                  .append(", 'Movie ").append(i).append("', ARRAY['action'], ")
                  .append(generateEmbeddingLiteral(baseId + i)).append(")");
            }
            TableResult insertResult = tEnv.executeSql(sb.toString());
            insertResult.await();
            assertStoredRows(tEnv, "milvus_batch", titles);
        }

        // ---- Sink: INSERT with single row ----

        @Test
        void testSingleInsert() throws Exception {
            StreamTableEnvironment tEnv = createTableEnv();
            createMilvusTable(tEnv, "milvus_single");

            long id = System.currentTimeMillis();

            TableResult insertResult = tEnv.executeSql(
                "INSERT INTO milvus_single VALUES\n" +
                "  (" + id + ", 'Solo Movie', ARRAY['sci-fi'], " + generateEmbeddingLiteral(id) + ")"
            );
            insertResult.await();
            assertStoredRows(tEnv, "milvus_single", Map.of(id, "Solo Movie"));
        }

        // ---- Helpers for read-back verification ----

        /**
         * Builds a MilvusHandler with the same config derivation as
         * MilvusDynamicTableFactory, to read back rows by primary key.
         */
        private MilvusHandler createReadBackHandler(String database, String tableName) {
            ResolvedSchema schema = new ResolvedSchema(
                    Arrays.asList(
                            Column.physical("id", DataTypes.BIGINT()),
                            Column.physical("title", DataTypes.STRING()),
                            Column.physical("genres", DataTypes.ARRAY(DataTypes.STRING())),
                            Column.physical("embedding", DataTypes.ARRAY(DataTypes.DOUBLE()))),
                    Collections.emptyList(),
                    UniqueConstraint.primaryKey("pk", Collections.singletonList("id")));

            Map<String, String> options = Map.of(
                    "url", MILVUS_URL, "token", MILVUS_TOKEN, "database", MILVUS_DB, "collection", TEST_COLLECTION);
            MilvusConfig config = MilvusOptions.fromMetadata(
                    FlinkSchemaUtils.getConnectorTableMetadata(database, tableName, options, schema));
            return new MilvusHandler(config);
        }

        /**
         * Generates a 64-dimensional embedding as Double[], using the same formula as
         * {@link #generateEmbeddingLiteral(long)}.
         */
        private Double[] generateEmbeddingArray(long seed) {
            Double[] values = new Double[EMBEDDING_DIM];
            for (int i = 0; i < EMBEDDING_DIM; i++) {
                values[i] = ((seed + i * 7) % 100) / 100.0;
            }
            return values;
        }

        /**
         * Reads rows back by primary key, polling until the expected number of rows
         * is visible. Milvus's default (bounded) consistency makes freshly written
         * or deleted rows visible with a short delay.
         */
        private Map<Object, List<Object[]>> awaitRows(
                MilvusHandler handler, Set<Object> ids, int expectedSize) throws Exception {
            Map<Object, List<Object[]>> rows = handler.getByPrimaryKey(ids);
            for (int i = 0; i < 20 && rows.size() != expectedSize; i++) {
                Thread.sleep(500);
                rows = handler.getByPrimaryKey(ids);
            }
            return rows;
        }

        private Map<Object, List<Object[]>> assertStoredRows(
                StreamTableEnvironment environment, String table, Map<Long, String> expected)
                throws Exception {
            var handler = createReadBackHandler(environment.getCurrentDatabase(), table);
            var rows = awaitRows(handler, Set.copyOf(expected.keySet()), expected.size());
            assertEquals(expected.keySet(), rows.keySet(), "All inserted rows must be visible in Milvus");
            expected.forEach((id, title) -> {
                assertEquals(1, rows.get(id).size(), "Row count for id " + id);
                Object[] row = rows.get(id).get(0);
                assertEquals(title, row[1], "Title for id " + id);
                assertEmbedding(row[3], id);
            });
            return rows;
        }

        private void assertEmbedding(Object value, long seed) {
            List<?> actual = assertInstanceOf(List.class, value);
            Double[] expected = generateEmbeddingArray(seed);
            assertEquals(expected.length, actual.size(), "Vector dimension");
            for (int i = 0; i < expected.length; i++) {
                assertEquals(expected[i], ((Number) actual.get(i)).doubleValue(), 1e-6, "Vector value at index " + i);
            }
        }

        // ---- Sink: INSERT verified by reading rows back from Milvus ----

        @Test
        void testInsertAndVerifyReadBack() throws Exception {
            StreamTableEnvironment tEnv = createTableEnv();
            createMilvusTable(tEnv, "milvus_verify");

            long baseId = System.currentTimeMillis();

            tEnv.executeSql(
                "INSERT INTO milvus_verify VALUES\n" +
                "  (" + baseId + ", 'Verify A', ARRAY['action'], " + generateEmbeddingLiteral(baseId) + "),\n" +
                "  (" + (baseId + 1) + ", 'Verify B', ARRAY['drama'], " + generateEmbeddingLiteral(baseId + 1) + ")"
            ).await();

            var rows = assertStoredRows(tEnv, "milvus_verify", Map.of(baseId, "Verify A", baseId + 1, "Verify B"));
            assertEquals(List.of("action"), rows.get(baseId).get(0)[2]);
            assertEquals(List.of("drama"), rows.get(baseId + 1).get(0)[2]);
        }

        @ParameterizedTest(name = "batch size {0}")
        @ValueSource(ints = {1, 10})
        void appliesChangelogInOrderAcrossBatchSizes(int batchSize) throws Exception {
            var env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(1);
            var tEnv = StreamTableEnvironment.create(env);
            createMilvusTable(tEnv, "milvus_changelog", batchSize);

            long updated = System.currentTimeMillis();
            long reinserted = updated + 1;
            long untouched = updated + 2;
            long deleted = updated + 3;
            var changelog = env.fromElements(
                    movieChange(RowKind.INSERT, updated, "original", updated),
                    movieChange(RowKind.INSERT, reinserted, "original", reinserted),
                    movieChange(RowKind.INSERT, untouched, "untouched", untouched),
                    movieChange(RowKind.INSERT, deleted, "deleted", deleted),
                    movieChange(RowKind.UPDATE_BEFORE, updated, "original", updated),
                    movieChange(RowKind.UPDATE_AFTER, updated, "updated", updated + 10),
                    movieChange(RowKind.DELETE, reinserted, "original", reinserted),
                    movieChange(RowKind.DELETE, deleted, "deleted", deleted),
                    movieChange(RowKind.INSERT, reinserted, "reinserted", reinserted + 20));
            tEnv.fromChangelogStream(changelog).executeInsert("milvus_changelog").await();

            var result = collectionClient.query(QueryReq.builder().databaseName(MILVUS_DB).collectionName(TEST_COLLECTION)
                    .ids(List.of(updated, reinserted, untouched, deleted))
                    .outputFields(List.of("id", "title", "genres", "embedding"))
                    .consistencyLevel(ConsistencyLevel.STRONG).build());
            var rows = result.getQueryResults().stream().map(QueryResp.QueryResult::getEntity)
                    .collect(Collectors.toMap(row -> ((Number) row.get("id")).longValue(), row -> row));
            assertEquals(Set.of(updated, reinserted, untouched), rows.keySet());
            assertMovie(rows.get(updated), "updated", updated + 10);
            assertMovie(rows.get(reinserted), "reinserted", reinserted + 20);
            assertMovie(rows.get(untouched), "untouched", untouched);
        }

        private Row movieChange(RowKind kind, long id, String title, long seed) {
            return Row.ofKind(kind, id, title, new String[]{title}, generateEmbeddingArray(seed));
        }

        private void assertMovie(Map<String, Object> row, String title, long seed) {
            assertEquals(title, row.get("title"));
            assertEquals(List.of(title), row.get("genres"));
            assertEmbedding(row.get("embedding"), seed);
        }
    }
}
