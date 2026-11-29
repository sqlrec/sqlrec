package com.sqlrec.connectors.mongodb.handler;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.connectors.mongodb.calcite.MongoCalciteTable;
import com.sqlrec.connectors.mongodb.config.MongoConfig;
import com.sqlrec.connectors.mongodb.utils.MongoClientUtils;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end coverage for SQLRec's custom FilterableTableScan residual-filter contract. */
@Tag("integration")
class MongoCalciteResidualFilterTest {

    private static final String MONGO_URI = "mongodb://sqlrec:abc123456@"
            + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":30029";
    private static final String DATABASE = "sqlrec_test";
    private final String collectionName = "test_calcite_residual_filter_" + UUID.randomUUID();

    private MongoClient mongoClient;
    private CalciteSchema schema;

    @BeforeEach
    void setUp() {
        MongoConfig config = new MongoConfig();
        config.uri = MONGO_URI;
        config.database = DATABASE;
        config.collection = collectionName;
        config.primaryKey = "id";
        config.primaryKeyIndex = 0;
        config.fieldSchemas = List.of(
                new FieldSchema("id", "INTEGER"),
                new FieldSchema("name", "VARCHAR"),
                new FieldSchema("age", "INTEGER"),
                new FieldSchema("priority", "INTEGER"));
        mongoClient = MongoClients.create(MONGO_URI);
        schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("users", new MongoCalciteTable(config));
    }

    @AfterEach
    void tearDown() {
        try {
            if (mongoClient != null) {
                MongoDatabase database = mongoClient.getDatabase(DATABASE);
                database.getCollection(collectionName).drop();
            }
        } finally {
            if (mongoClient != null) {
                mongoClient.close();
            }
            MongoClientUtils.closeAll();
        }
    }

    @Test
    void columnComparisonAndResidualOrBothRestrictTheResult() throws Exception {
        collection().insertMany(List.of(
                new Document("id", 1).append("name", "Bob").append("age", 1),
                new Document("id", 2).append("name", "Alice").append("age", 3),
                new Document("id", 3).append("name", "Bob").append("age", 3),
                new Document("id", 4).append("name", "Alice").append("age", 0)));
        BindableInterface bindable = compile("SELECT id FROM users "
                + "WHERE id <= age AND (id = 1 OR name SIMILAR TO 'A%') ORDER BY id");
        assertTrue(bindable.getPhysicalPlan().contains("FilterableTableScan"), bindable::getPhysicalPlan);
        assertTrue(bindable.getPhysicalPlan().contains("EnumerableCalc"), bindable::getPhysicalPlan);
        // Row 3 matches only the column comparison. Row 4 matches only the residual OR.
        assertEquals(List.of(1, 2), readIds(bindable));
    }

    @Test
    void disjointRangesKeepTheRightEndpointsAndIncludeNullAndMissingFields() throws Exception {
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
        BindableInterface bindable = compile("SELECT id FROM users WHERE (priority >= 10 AND priority < 20) "
                + "OR (priority > 21 AND priority <= 25) OR priority IS NULL ORDER BY id");
        String plan = bindable.getPhysicalPlan();
        assertTrue(plan.contains("FilterableTableScan"), plan);
        assertTrue(plan.contains("SEARCH"), plan);
        assertEquals(List.of(2, 3, 6, 7, 9, 10), readIds(bindable));
    }

    @Test
    void escapedLikePreservesLiteralUnderscoresAndMatchesLineBreaks() throws Exception {
        collection().insertMany(List.of(
                new Document("id", 1).append("name", "A_"),
                new Document("id", 2).append("name", "A_\nline"),
                new Document("id", 3).append("name", "AX"),
                new Document("id", 4).append("name", "B_"),
                new Document("id", 5).append("name", null)));
        BindableInterface bindable = compile("SELECT id FROM users WHERE name LIKE 'A!_%' ESCAPE '!' ORDER BY id");
        assertTrue(bindable.getPhysicalPlan().contains("FilterableTableScan"), bindable::getPhysicalPlan);
        assertEquals(List.of(1, 2), readIds(bindable));
    }

    private MongoCollection<Document> collection() {
        return mongoClient.getDatabase(DATABASE).getCollection(collectionName);
    }

    private BindableInterface compile(String sql) throws Exception {
        return NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
    }

    private List<Integer> readIds(BindableInterface bindable) {
        List<Integer> ids = new ArrayList<>();
        Enumerable<Object[]> result = bindable.bind(schema, new ExecuteContextImpl(schema));
        for (Object[] row : result) {
            ids.add(((Number) row[0]).intValue());
        }

        return ids;
    }
}
