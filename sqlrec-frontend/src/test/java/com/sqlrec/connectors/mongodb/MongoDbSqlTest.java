package com.sqlrec.connectors.mongodb;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.IndexOptions;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.connectors.ConnectorSqlMatrix;
import com.sqlrec.connectors.ConnectorSqlMatrix.KeyType;
import com.sqlrec.connectors.JsonColumnTypes;
import com.sqlrec.connectors.mongodb.calcite.MongoCalciteTable;
import com.sqlrec.connectors.mongodb.config.MongoConfig;
import com.sqlrec.connectors.mongodb.utils.MongoClientUtils;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.bson.Document;
import org.bson.types.Binary;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
class MongoDbSqlTest {
    private static final String MONGO_URI = "mongodb://sqlrec:abc123456@" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":30029";
    private static final String TEST_DATABASE = "sqlrec_test";
    private final String collectionName = "sqlrec_mongo_test_"
            + UUID.randomUUID().toString().replace("-", "");
    private MongoClient collectionClient;

    @BeforeEach
    void createTestCollection() {
        collectionClient = MongoClients.create(MONGO_URI);
        collectionClient.getDatabase(TEST_DATABASE).createCollection(collectionName);
        collectionClient.getDatabase(TEST_DATABASE).getCollection(collectionName)
                .createIndex(new Document("id", 1), new IndexOptions().unique(true));
    }

    @AfterEach
    void dropTestCollection() {
        if (collectionClient == null) {
            return;
        }
        try {
            collectionClient.getDatabase(TEST_DATABASE).getCollection(collectionName).drop();
        } finally {
            try {
                collectionClient.close();
            } finally {
                MongoClientUtils.closeAll();
            }
        }
    }

    @Test
    void insertsReadsUpsertsAndDeletesDocuments() throws Exception {
        var table = mongoTable(List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("name", "VARCHAR"),
                new FieldSchema("age", "INTEGER")));
        CalciteSchema schema = schema(table);
        new SqlTestCase("select * from t1", List.of()).test(schema);
        new SqlTestCase("insert into t1 values (1, 'Alice', 30), (2, 'Bob', 25), (3, 'Charlie', 35)",
                List.<Object[]>of(new Object[]{3L})).test(schema);

        // verify insert results
        new SqlTestCase("select * from t1 where id = 1",
                Collections.singletonList(new Object[]{1, "Alice", 30})).test(schema);
        new SqlTestCase("select * from t1 where id = 3",
                Collections.singletonList(new Object[]{3, "Charlie", 35})).test(schema);

        // select with filter
        new SqlTestCase("select * from t1 where age > 25 order by id",
                Arrays.asList(new Object[]{1, "Alice", 30}, new Object[]{3, "Charlie", 35})).test(schema);

        // select with multiple filters
        new SqlTestCase("select * from t1 where id = 2 and name = 'Bob'",
                Collections.singletonList(new Object[]{2, "Bob", 25})).test(schema);

        // upsert: insert with same primary key updates the row
        new SqlTestCase("insert into t1 (id, name, age) values (1, 'Alice2', 31)", null).test(schema);
        new SqlTestCase("select * from t1 where id = 1",
                Collections.singletonList(new Object[]{1, "Alice2", 31})).test(schema);

        // delete
        new SqlTestCase("delete from t1 where id = 3", null).test(schema);
        new SqlTestCase("select * from t1 where id = 3",
                Collections.emptyList()).test(schema);
    }

    @Test
    void joinsDocumentsOnPrimaryAndNonPrimaryKeys() throws Exception {
        var table = mongoTable(List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("name", "VARCHAR"),
                new FieldSchema("age", "INTEGER")));
        CalciteSchema schema = schema(table);
        new SqlTestCase("insert into t1 values (1, 'Alice2', 31), (2, 'Bob', 25)",
                List.<Object[]>of(new Object[]{2L})).test(schema);
        // join with local table
        new SqlTestCase("select * from t2 join t1 on t2.id = t1.id order by t2.id",
                Arrays.asList(new Object[]{1, "Alice", 1, "Alice2", 31}, new Object[]{2, "Bob", 2, "Bob", 25})).test(schema);

        // left join
        new SqlTestCase("select * from t2 left join t1 on t2.id = t1.id order by t2.id",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice2", 31},
                        new Object[]{2, "Bob", 2, "Bob", 25},
                        new Object[]{3, "Charlie", null, null, null}
                )).test(schema);

        // join with filter
        new SqlTestCase("select * from t2 join t1 on t2.id = t1.id where t1.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, "Alice", 1, "Alice2", 31})).test(schema);

        // select with projection
        new SqlTestCase("select t1.id, t1.name from t2 join t1 on t2.id = t1.id order by t2.id",
                Arrays.asList(new Object[]{1, "Alice2"}, new Object[]{2, "Bob"})).test(schema);

        // join on non-primary-key column
        new SqlTestCase("select * from t2 join t1 on t2.name = t1.name order by t2.id",
                Collections.singletonList(new Object[]{2, "Bob", 2, "Bob", 25})).test(schema);

        // left join on non-primary-key column
        new SqlTestCase("select * from t2 left join t1 on t2.name = t1.name order by t2.id",
                Arrays.asList(
                        new Object[]{1, "Alice", null, null, null},
                        new Object[]{2, "Bob", 2, "Bob", 25},
                        new Object[]{3, "Charlie", null, null, null}
                )).test(schema);
    }

    @Test
    void updatesLookupKeysAndInvalidatesCacheAfterPartialBatchFailure() throws Exception {
        var table = mongoTable(List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("name", "VARCHAR"),
                new FieldSchema("age", "INTEGER")));
        CalciteSchema schema = schema(table);
        new SqlTestCase("insert into t1 values (1, 'Alice2', 31), (2, 'Bob', 25)",
                List.<Object[]>of(new Object[]{2L})).test(schema);
        var collection = collectionClient.getDatabase(TEST_DATABASE).getCollection(collectionName);
        var originalId = collection.find(new Document("id", 1)).first().get("_id");
        collection.updateOne(new Document("id", 1), new Document("$set", new Document("extra", "keep")));
        new SqlTestCase("update t1 set id = id + 10 where id in (1, 2)",
                Collections.singletonList(new Object[]{2L})).test(schema);
        new SqlTestCase("select * from t1 where id = 1", Collections.emptyList()).test(schema);
        new SqlTestCase("select * from t1 where id = 2", Collections.emptyList()).test(schema);
        new SqlTestCase("select * from t1 where id = 11",
                Collections.singletonList(new Object[]{11, "Alice2", 31})).test(schema);
        new SqlTestCase("select * from t1 where id = 12",
                Collections.singletonList(new Object[]{12, "Bob", 25})).test(schema);
        var updated = collection.find(new Document("id", 11)).first();
        assertEquals(originalId, updated.get("_id"));
        assertEquals("keep", updated.getString("extra"));

        new SqlTestCase("update t1 set id = 12, name = 'Conflict' where id = 11", null,
                new RuntimeException("E11000")).test(schema);
        new SqlTestCase("select * from t1 where id in (11, 12) order by id",
                Arrays.asList(new Object[]{11, "Alice2", 31}, new Object[]{12, "Bob", 25})).test(schema);
        new SqlTestCase("update t1 set id = 13 where id = 1",
                Collections.singletonList(new Object[]{0L})).test(schema);
        new SqlTestCase("select * from t1 where id = 13", Collections.emptyList()).test(schema);

        Set<Object> oldKeys = Set.of(11, 12);
        table.getByPrimaryKey(oldKeys);
        assertEquals(oldKeys, table.getCachedByPrimaryKey(oldKeys).keySet());
        var rows = (MongoCalciteTable.MongoCollection) table.getModifiableCollection();
        var failure = assertThrows(MongoBulkWriteException.class, () -> rows.replaceAll(
                List.of(new Object[]{11, "Alice2", 31}, new Object[]{12, "Bob", 25}),
                List.of(new Object[]{13, "Alice2", 31}, new Object[]{13, "Bob", 25}), List.of(0)));
        assertEquals(11000, failure.getWriteErrors().get(0).getCode());
        assertTrue(table.getCachedByPrimaryKey(oldKeys).isEmpty());
        new SqlTestCase("select * from t1 where id = 11", Collections.emptyList()).test(schema);
        new SqlTestCase("select * from t1 where id in (12, 13) order by id",
                Arrays.asList(new Object[]{12, "Bob", 25}, new Object[]{13, "Alice2", 31})).test(schema);

        // cleanup
        new SqlTestCase("delete from t1 where id = 12", null).test(schema);
        new SqlTestCase("delete from t1 where id = 13", null).test(schema);
    }

    @Test
    void adaptsBsonTemporalAndBinaryValuesInExpressionsAndFilters() throws Exception {
        var schema = schema(mongoTable(List.of(new FieldSchema("id", "INTEGER"),
                new FieldSchema("day_value", "DATE"), new FieldSchema("time_value", "TIME(3)"),
                new FieldSchema("ts", "TIMESTAMP(3)"), new FieldSchema("payload", "VARBINARY"),
                new FieldSchema("timestamps", "ARRAY<TIMESTAMP(3)>"),
                new FieldSchema("payloads", "ARRAY<VARBINARY>"))));
        Date day = Date.from(Instant.parse("1969-12-31T00:00:00Z"));
        Date time = Date.from(Instant.parse("1970-01-01T12:34:56.123Z"));
        Date timestamp = Date.from(Instant.parse("2024-02-29T12:34:56.123Z"));
        Binary binary = new Binary(new byte[]{0, (byte) 255});
        var collection = collectionClient.getDatabase(TEST_DATABASE).getCollection(collectionName);
        collection.insertOne(new Document("id", 1).append("day_value", day).append("time_value", time)
                .append("ts", timestamp).append("payload", binary)
                .append("timestamps", Arrays.asList(timestamp, null)).append("payloads", Arrays.asList(binary, null)));

        new SqlTestCase("""
                select cast(day_value as varchar), time_value, cast(ts as varchar),
                       octet_length(payload), cast(timestamps[1] as varchar),
                       octet_length(payloads[1]), timestamps[2] is null, payloads[2] is null
                from t1 where id = 1
                """, List.<Object[]>of(new Object[]{"1969-12-31", 45_296_123, "2024-02-29 12:34:56", 2,
                "2024-02-29 12:34:56", 2, true, true})).test(schema);
        new SqlTestCase("""
                select id from t1 where ts = timestamp '2024-02-29 12:34:56.123' and payload = X'00FF'
                """, List.<Object[]>of(new Object[]{1})).test(schema);
        new SqlTestCase("""
                insert into t1 values
                    (2, date '1969-12-31', time '12:34:56.123', timestamp '2024-02-29 12:34:56.123', X'00FF',
                     ARRAY[timestamp '2024-02-29 12:34:56.123', cast(null as timestamp(3))],
                     ARRAY[X'00FF', cast(null as varbinary)])
                """, List.<Object[]>of(new Object[]{1L})).test(schema);
        Document written = collection.find(new Document("id", 2)).first();
        assertNotNull(written);
        assertEquals(day, written.getDate("day_value"));
        assertEquals(time, written.getDate("time_value"));
        assertEquals(timestamp, written.getDate("ts"));
        assertEquals(binary, written.get("payload", Binary.class));
        assertEquals(Arrays.asList(timestamp, null), written.getList("timestamps", Date.class));
        assertEquals(Arrays.asList(binary, null), written.getList("payloads", Binary.class));
        new SqlTestCase("""
                select id from t1 where day_value = date '1969-12-31' and time_value = time '12:34:56.123'
                    and ts = timestamp '2024-02-29 12:34:56.123' and payload = X'00FF' order by id
                """, List.of(new Object[]{1}, new Object[]{2})).test(schema);
    }

    @Test
    void upsertsLooksUpUpdatesAndDeletesBsonTimestampKeys() throws Exception {
        var table = mongoTable(List.of(new FieldSchema("id", "TIMESTAMP(3)"),
                new FieldSchema("label", "VARCHAR")));
        var schema = schema(table);
        var collection = collectionClient.getDatabase(TEST_DATABASE).getCollection(collectionName);
        var key = Date.from(Instant.parse("2024-02-29T12:34:56.123Z"));
        collection.insertOne(new Document("id", key).append("label", "native"));

        new SqlTestCase("insert into t1 values (timestamp '2024-02-29 12:34:56.123', 'upserted')",
                List.<Object[]>of(new Object[]{1L})).test(schema);
        assertEquals(1L, collection.countDocuments());
        new SqlTestCase("select label from t1 where id = timestamp '2024-02-29 12:34:56.123'",
                List.<Object[]>of(new Object[]{"upserted"})).test(schema);
        new SqlTestCase("update t1 set label = 'updated' where id = timestamp '2024-02-29 12:34:56.123'",
                List.<Object[]>of(new Object[]{1L})).test(schema);
        Document updated = collection.find(new Document("id", key)).first();
        assertNotNull(updated);
        assertEquals("updated", updated.getString("label"));
        new SqlTestCase("delete from t1 where id = timestamp '2024-02-29 12:34:56.123'",
                List.<Object[]>of(new Object[]{1L})).test(schema);
        assertEquals(0L, collection.countDocuments());
    }

    @Test
    void adaptsBsonScalarArrayAndMapColumns() throws Exception {
        var schema = schema(mongoTable(JsonColumnTypes.FIELDS));
        schema.add("typed_input", JsonColumnTypes.inputTable());
        new SqlTestCase("insert into t1 select * from typed_input",
                List.<Object[]>of(new Object[]{2L})).test(schema);

        List<Object[]> expected = JsonColumnTypes.rows();
        new SqlTestCase("select * from t1 order by id", expected.reversed()).test(schema);
        new SqlTestCase("select * from t1 where id = " + JsonColumnTypes.LARGE_KEY, expected.subList(0, 1))
                .test(schema);
    }

    @Test
    void sqlAndBsonPreserveLongsArraysMapsBooleansAndNulls() throws Exception {
        var table = mongoTable(List.of(
                new FieldSchema("id", "BIGINT"), new FieldSchema("label", "VARCHAR"),
                new FieldSchema("score", "DOUBLE"), new FieldSchema("active", "BOOLEAN"),
                new FieldSchema("tags", "ARRAY<VARCHAR>"), new FieldSchema("counts", "MAP<VARCHAR, BIGINT>"),
                new FieldSchema("note", "VARCHAR")));
        var schema = schema(table);
        var rows = Linq4j.asEnumerable(new Object[][]{
                {9007199254740993L, "电影", 3.125d, true, List.of("red", "blue"), Map.of("views", 7L), null},
                {9007199254740994L, "é", -0.5d, false, List.of("green"), Map.of("views", 0L), "ready"}
        });
        schema.add("input_rows", new CacheTable("input_rows", rows, table.getRowType(new JavaTypeFactoryImpl()).getFieldList()));
        new SqlTestCase("insert into t1 select * from input_rows", List.<Object[]>of(new Object[]{2L})).test(schema);

        var collection = collectionClient.getDatabase(TEST_DATABASE).getCollection(collectionName);
        Document first = collection.find(new Document("id", 9007199254740993L)).first();
        assertNotNull(first);
        assertEquals(9007199254740993L, first.getLong("id"));
        assertEquals(3.125d, first.getDouble("score"));
        assertEquals(true, first.getBoolean("active"));
        assertEquals(List.of("red", "blue"), first.getList("tags", String.class));
        assertEquals(new Document("views", 7L), first.get("counts"));
        assertTrue(first.containsKey("note"));
        assertNull(first.get("note"));

        new SqlTestCase("select * from t1 where id = 9007199254740994",
                List.<Object[]>of(new Object[]{9007199254740994L, "é", -0.5d, false,
                        List.of("green"), Map.of("views", 0L), "ready"})).test(schema);
        new SqlTestCase("select * from t1 where score >= 3.125 and active = true and note is null",
                List.<Object[]>of(new Object[]{9007199254740993L, "电影", 3.125d, true,
                        List.of("red", "blue"), Map.of("views", 7L), null})).test(schema);
    }

    @ParameterizedTest
    @EnumSource(KeyType.class)
    void comparesMongoPredicatesAndJoinsWithInMemorySql(KeyType keyType) throws Exception {
        var table = mongoTable(ConnectorSqlMatrix.fields(keyType), 0);
        var schema = ConnectorSqlMatrix.schema(table);
        ConnectorSqlMatrix.seed(schema, keyType, false);
        if (keyType == KeyType.BIGINT) {
            ConnectorSqlMatrix.assertFilters(schema, false);
        }
        ConnectorSqlMatrix.assertJoins(schema, keyType, false);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checksMongoWriteVisibilityAndOrderedBatchFailureWithAndWithoutCache(boolean cacheEnabled) throws Exception {
        var table = mongoTable(ConnectorSqlMatrix.fields(KeyType.BIGINT), cacheEnabled ? 32 : 0);
        var schema = ConnectorSqlMatrix.schema(table);
        ConnectorSqlMatrix.assertCachedWrites(schema, table, cacheEnabled);
        ConnectorSqlMatrix.check(schema, """
                INSERT INTO matrix_items VALUES (10, 'first', 100), (20, 'second', 200), (30, 'third', 300)
                """, 3L);
        Set<Object> oldKeys = Set.of(10L, 20L, 30L);
        table.getByPrimaryKey(oldKeys);
        assertEquals(cacheEnabled ? oldKeys : Set.of(), table.getCachedByPrimaryKey(oldKeys).keySet());

        var rows = (MongoCalciteTable.MongoCollection) table.getModifiableCollection();
        var failure = assertThrows(MongoBulkWriteException.class, () -> rows.replaceAll(
                List.of(new Object[]{10L, "first", 100}, new Object[]{20L, "second", 200},
                        new Object[]{30L, "third", 300}),
                List.of(new Object[]{11L, "moved", 100}, new Object[]{2L, "conflict", 200},
                        new Object[]{31L, "not applied", 300}), List.of(0, 1)));
        assertEquals(11000, failure.getWriteErrors().getFirst().getCode());
        assertTrue(table.getCachedByPrimaryKey(oldKeys).isEmpty());
        ConnectorSqlMatrix.check(schema, "SELECT id FROM matrix_items ORDER BY id", 2L, 11L, 20L, 30L);
        var moved = collection().find(new Document("id", 11L)).first();
        assertNotNull(moved);
        assertEquals("moved", moved.getString("label"));
        ConnectorSqlMatrix.check(schema, "SELECT label FROM matrix_items WHERE id >= 20 ORDER BY id", "second", "third");
    }

    private static CalciteSchema schema(MongoCalciteTable table) {
        var schema = CalciteSchema.createRootSchema(false);
        var database = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        database.add("t1", table);
        database.add("t2", new InputTable());
        return schema;
    }

    private MongoCalciteTable mongoTable(List<FieldSchema> fieldSchemas) {
        return mongoTable(fieldSchemas, 100000);
    }

    private MongoCalciteTable mongoTable(List<FieldSchema> fieldSchemas, int maxCacheSize) {
        MongoConfig mongoConfig = new MongoConfig();
        mongoConfig.uri = MONGO_URI;
        mongoConfig.database = TEST_DATABASE;
        mongoConfig.collection = collectionName;
        mongoConfig.fieldSchemas = fieldSchemas;
        mongoConfig.primaryKey = "id";
        mongoConfig.primaryKeyIndex = 0;
        mongoConfig.maxCacheSize = maxCacheSize;
        mongoConfig.cacheTtl = 30;

        return new MongoCalciteTable(mongoConfig);
    }

    private static final class InputTable extends SqlRecTable implements ScannableTable {
        @Override
        public @Nullable Enumerable<Object[]> scan(DataContext root) {
            return Linq4j.asEnumerable(new Object[][]{
                    {1, "Alice"},
                    {2, "Bob"},
                    {3, "Charlie"}
            });
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            return typeFactory.builder()
                    .add("ID", SqlTypeName.INTEGER)
                    .add("NAME", SqlTypeName.VARCHAR, 20)
                    .build();
        }
    }

    @Test
    void columnComparisonAndResidualOrBothRestrictTheResult() throws Exception {
        var schema = residualFilterSchema();
        collection().insertMany(List.of(
                new Document("id", 1).append("name", "Bob").append("age", 1),
                new Document("id", 2).append("name", "Alice").append("age", 3),
                new Document("id", 3).append("name", "Bob").append("age", 3),
                new Document("id", 4).append("name", "Alice").append("age", 0)));
        BindableInterface bindable = compileResidualQuery(schema, "SELECT id FROM users "
                + "WHERE id <= age AND (id = 1 OR name SIMILAR TO 'A%') ORDER BY id");
        assertTrue(bindable.getPhysicalPlan().contains("FilterableTableScan"), bindable::getPhysicalPlan);
        assertTrue(bindable.getPhysicalPlan().contains("EnumerableCalc"), bindable::getPhysicalPlan);
        // Row 3 matches only the column comparison. Row 4 matches only the residual OR.
        assertEquals(List.of(1, 2), readIds(schema, bindable));
    }

    @Test
    void disjointRangesKeepTheRightEndpointsAndIncludeNullAndMissingFields() throws Exception {
        var schema = residualFilterSchema();
        collection().insertMany(List.of(
                new Document("id", 1).append("priority", 9),
                new Document("id", 2).append("priority", 10),
                new Document("id", 3).append("priority", 19),
                new Document("id", 4).append("priority", 20),
                new Document("id", 5).append("priority", 21),
                new Document("id", 6).append("priority", 22),
                new Document("id", 7).append("priority", 25),
                new Document("id", 8).append("priority", 26),
                new Document("id", 9).append("priority", null),
                new Document("id", 10)));
        BindableInterface bindable = compileResidualQuery(schema, "SELECT id FROM users WHERE (priority >= 10 AND priority < 20) "
                + "OR (priority > 21 AND priority <= 25) OR priority IS NULL ORDER BY id");
        String plan = bindable.getPhysicalPlan();
        assertTrue(plan.contains("FilterableTableScan"), plan);
        assertTrue(plan.contains("SEARCH"), plan);
        assertEquals(List.of(2, 3, 6, 7, 9, 10), readIds(schema, bindable));
    }

    @Test
    void escapedLikePreservesLiteralUnderscoresAndMatchesLineBreaks() throws Exception {
        var schema = residualFilterSchema();
        collection().insertMany(List.of(
                new Document("id", 1).append("name", "A_"),
                new Document("id", 2).append("name", "A_\nline"),
                new Document("id", 3).append("name", "AX"),
                new Document("id", 4).append("name", "B_"),
                new Document("id", 5).append("name", null)));
        BindableInterface bindable = compileResidualQuery(schema, "SELECT id FROM users WHERE name LIKE 'A!_%' ESCAPE '!' ORDER BY id");
        assertTrue(bindable.getPhysicalPlan().contains("FilterableTableScan"), bindable::getPhysicalPlan);
        assertEquals(List.of(1, 2), readIds(schema, bindable));
    }

    private MongoCollection<Document> collection() {
        return collectionClient.getDatabase(TEST_DATABASE).getCollection(collectionName);
    }

    private static BindableInterface compileResidualQuery(CalciteSchema schema, String sql) throws Exception {
        return NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
    }

    private static List<Integer> readIds(CalciteSchema schema, BindableInterface bindable) {
        List<Integer> ids = new ArrayList<>();
        Enumerable<Object[]> result = bindable.bind(schema, new ExecuteContextImpl(schema));
        for (Object[] row : result) {
            ids.add(((Number) row[0]).intValue());
        }

        return ids;
    }

    private CalciteSchema residualFilterSchema() {
        var table = mongoTable(List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("name", "VARCHAR"),
                new FieldSchema("age", "INTEGER"), new FieldSchema("priority", "INTEGER")), 0);
        var schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("users", table);
        return schema;
    }
}
