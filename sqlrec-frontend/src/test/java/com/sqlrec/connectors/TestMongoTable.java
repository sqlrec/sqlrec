package com.sqlrec.connectors;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.IndexOptions;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.connectors.mongodb.calcite.MongoCalciteTable;
import com.sqlrec.connectors.mongodb.config.MongoConfig;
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
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;

import java.util.Arrays;
import java.util.Collections;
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
public class TestMongoTable {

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
            collectionClient.close();
        }
    }

    @Test
    public void testMongoTable() throws Exception {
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
        new SqlTestCase("select * from t1 where age > 25",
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

        // join with local table
        new SqlTestCase("select * from t2 join t1 on t2.id = t1.id",
                Arrays.asList(new Object[]{1, "Alice", 1, "Alice2", 31}, new Object[]{2, "Bob", 2, "Bob", 25})).test(schema);

        // left join
        new SqlTestCase("select * from t2 left join t1 on t2.id = t1.id",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice2", 31},
                        new Object[]{2, "Bob", 2, "Bob", 25},
                        new Object[]{3, "Charlie", null, null, null}
                )).test(schema);

        // join with filter
        new SqlTestCase("select * from t2 join t1 on t2.id = t1.id where t1.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, "Alice", 1, "Alice2", 31})).test(schema);

        // select with projection
        new SqlTestCase("select t1.id, t1.name from t2 join t1 on t2.id = t1.id",
                Arrays.asList(new Object[]{1, "Alice2"}, new Object[]{2, "Bob"})).test(schema);

        // join on non-primary-key column
        new SqlTestCase("select * from t2 join t1 on t2.name = t1.name",
                Collections.singletonList(new Object[]{2, "Bob", 2, "Bob", 25})).test(schema);

        // left join on non-primary-key column
        new SqlTestCase("select * from t2 left join t1 on t2.name = t1.name",
                Arrays.asList(
                        new Object[]{1, "Alice", null, null, null},
                        new Object[]{2, "Bob", 2, "Bob", 25},
                        new Object[]{3, "Charlie", null, null, null}
                )).test(schema);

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
                List.of(new Object[]{13, "Alice2", 31}, new Object[]{13, "Bob", 25})));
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

    private CalciteSchema schema(MongoCalciteTable table) {
        var schema = CalciteSchema.createRootSchema(false);
        var database = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        database.add("t1", table);
        database.add("t2", new MyTable());
        return schema;
    }

    private MongoCalciteTable mongoTable(List<FieldSchema> fieldSchemas) {
        MongoConfig mongoConfig = new MongoConfig();
        mongoConfig.uri = MONGO_URI;
        mongoConfig.database = TEST_DATABASE;
        mongoConfig.collection = collectionName;
        mongoConfig.fieldSchemas = fieldSchemas;
        mongoConfig.primaryKey = "id";
        mongoConfig.primaryKeyIndex = 0;
        mongoConfig.maxCacheSize = 100000;
        mongoConfig.cacheTtl = 30;

        return new MongoCalciteTable(mongoConfig);
    }

    public static class MyTable extends SqlRecTable implements ScannableTable {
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
}
