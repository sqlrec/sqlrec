package com.sqlrec.connectors;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;

import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class ConnectorSqlMatrix {
    private static final String ITEMS = "matrix_items";
    private static final String REFERENCE = "matrix_reference";
    public static final String LENGTH_OR = "r.score = 10 OR CHAR_LENGTH(r.label) = 6";
    public static final String ESCAPED_LIKE = "r.label LIKE 'A!_%' ESCAPE '!'";
    private static final List<String> PREDICATES = List.of(
            "r.score NOT IN (10, NULL)",
            "r.score NOT IN (10, 20)",
            "r.score = 10 OR r.label = 'B_four'",
            LENGTH_OR,
            "r.score BETWEEN 10 AND 20",
            ESCAPED_LIKE,
            "r.score IS NULL OR r.label IS NULL");

    private ConnectorSqlMatrix() {}

    public enum KeyType {
        BIGINT, VARCHAR;

        public Object key(long id) {
            return this == BIGINT ? id : "key-" + id;
        }
    }

    public static List<FieldSchema> fields(KeyType keyType) {
        String idType = keyType == KeyType.VARCHAR ? "VARCHAR(32)" : keyType.name();
        return List.of(new FieldSchema("id", idType), new FieldSchema("label", "VARCHAR(64)"),
                new FieldSchema("score", "INTEGER"));
    }

    public static List<Object> seedKeys(KeyType keyType) {
        return List.of(keyType.key(1), keyType.key(2), keyType.key(3), keyType.key(4), keyType.key(5), keyType.key(6));
    }

    public static CalciteSchema schema(SqlRecKvTable items) {
        var schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add(ITEMS, items);
        return schema;
    }

    public static void seed(CalciteSchema schema, KeyType keyType, boolean withEmbedding) throws Exception {
        List<Object[]> rows = List.of(
                new Object[]{keyType.key(1), "A_one", 10},
                new Object[]{keyType.key(2), "A_two", 20},
                new Object[]{keyType.key(3), "AX", 30},
                new Object[]{keyType.key(4), "B_four", null},
                new Object[]{keyType.key(5), null, 10},
                new Object[]{keyType.key(6), "电影", 0});
        addTable(schema, REFERENCE, fields(keyType), rows);
        String embedding = withEmbedding ? ", ARRAY[CAST(1 AS FLOAT), CAST(0 AS FLOAT)]" : "";
        check(schema, "INSERT INTO " + ITEMS + " SELECT id, label, score" + embedding + " FROM " + REFERENCE,
                6L);
    }

    public static void assertFilters(CalciteSchema schema, KeyType keyType, boolean lookupOnly, String... unsupportedScans)
            throws Exception {
        String key = keyType == KeyType.VARCHAR ? "'key-1'" : "1";
        check(schema, "SELECT label FROM matrix_items WHERE id = " + key, "A_one");
        addTable(schema, "matrix_candidates", List.of(new FieldSchema("key_value", keyType.name())),
                seedKeys(keyType).stream().map(id -> new Object[]{id}).toList());
        Set<String> rejected = Set.of(unsupportedScans);
        for (String predicate : PREDICATES) {
            boolean rejectScan = rejected.contains(predicate);
            if (rejectScan) {
                String sql = "SELECT r.id FROM matrix_items r WHERE " + predicate + " ORDER BY r.id";
                new SqlTestCase(sql).setExpectedRootCause(new UnsupportedOperationException(
                        predicate.equals(LENGTH_OR) ? "CHAR_LENGTH" : "LIKE")).setDebugOutput(false).test(schema);
            }

            // A post-lookup WHERE runs in Calcite. Check the same predicate even for rejected scans.
            String from = lookupOnly || rejectScan ? "matrix_candidates c JOIN %s r ON c.key_value = r.id" : "%s r";
            assertSameRows(schema, "SELECT r.id FROM " + from + " WHERE " + predicate + " ORDER BY r.id");
        }
    }

    public static void assertJoins(CalciteSchema schema, KeyType keyType, boolean lookupOnly) throws Exception {
        // The numeric probe is INTEGER even though the stored key is BIGINT.
        Object first = keyType == KeyType.BIGINT ? (Object) 1 : keyType.key(1);
        Object third = keyType == KeyType.BIGINT ? (Object) 3 : keyType.key(3);
        Object missing = keyType == KeyType.BIGINT ? (Object) 99 : keyType.key(99);
        addTable(schema, "matrix_probes", List.of(new FieldSchema("seq", "INTEGER"),
                new FieldSchema("key_value", keyType == KeyType.BIGINT ? "INTEGER" : "VARCHAR"),
                new FieldSchema("score", "INTEGER")), List.of(
                new Object[]{1, first, 10}, new Object[]{2, first, 20}, new Object[]{3, missing, 3},
                new Object[]{4, null, null}, new Object[]{5, third, 30}));

        for (String join : List.of("INNER JOIN", "LEFT JOIN")) {
            String sql = "SELECT p.seq, r.id, r.label FROM matrix_probes p " + join
                    + " %s r ON p.key_value = r.id";
            assertSameRows(schema, sql + " ORDER BY p.seq");
            assertCannotPlan(schema, sql.replace("%s", ITEMS) + " AND p.score = r.score");

            String rightFilterInOn = sql + " AND r.score > 10 ORDER BY p.seq";
            if (lookupOnly) {
                new SqlTestCase(rightFilterInOn.replace("%s", ITEMS))
                        .setExpectedRootCause(new UnsupportedOperationException())
                        .setDebugOutput(false).test(schema);
            } else {
                assertSameRows(schema, rightFilterInOn);
            }
            assertSameRows(schema, sql + " WHERE r.score > 10 ORDER BY p.seq");
        }

        assertCannotPlan(schema, """
                SELECT p.seq, r.id FROM matrix_probes p LEFT JOIN matrix_items r ON p.seq = p.score
                """);
        assertCannotPlan(schema, """
                SELECT p.seq FROM matrix_probes p WHERE p.score NOT IN (SELECT score FROM matrix_items)
                """);
    }

    public static void assertCannotPlan(CalciteSchema schema, String sql) throws Exception {
        new SqlTestCase(sql, null, new RelOptPlanner.CannotPlanException(null)).setDebugOutput(false).test(schema);
    }

    public static void assertCachedWrites(CalciteSchema schema, SqlRecKvTable table, boolean cacheEnabled)
            throws Exception {
        Set<Object> original = Set.of(1L);
        Set<Object> moved = Set.of(3L);
        check(schema, "INSERT INTO matrix_items VALUES (1, 'initial', 10), (2, 'occupied', 20)", 2L);
        check(schema, "SELECT label FROM matrix_items WHERE id = 1", "initial");
        assertEquals(cacheEnabled ? original : Set.of(), table.getCachedByPrimaryKey(original).keySet());

        check(schema, "INSERT INTO matrix_items VALUES (1, 'upserted', 10)", 1L);
        assertTrue(table.getCachedByPrimaryKey(original).isEmpty());
        check(schema, "SELECT label FROM matrix_items WHERE id = 1", "upserted");
        check(schema, "UPDATE matrix_items SET label = 'updated' WHERE id = 1", 1L);
        assertTrue(table.getCachedByPrimaryKey(original).isEmpty());
        check(schema, "SELECT label FROM matrix_items WHERE id = 1", "updated");
        check(schema, "UPDATE matrix_items SET id = 3 WHERE id = 1", 1L);
        assertTrue(table.getCachedByPrimaryKey(original).isEmpty());
        check(schema, "SELECT label FROM matrix_items WHERE id = 1");
        check(schema, "SELECT label FROM matrix_items WHERE id = 3", "updated");
        check(schema, "DELETE FROM matrix_items WHERE id = 3", 1L);
        assertTrue(table.getCachedByPrimaryKey(moved).isEmpty());
        check(schema, "SELECT label FROM matrix_items WHERE id = 3");
    }

    public static void check(CalciteSchema schema, String sql, Object... expected) throws Exception {
        new SqlTestCase(sql, Arrays.stream(expected).map(value -> new Object[]{value}).toList())
                .setDebugOutput(false).test(schema);
    }

    private static void assertSameRows(CalciteSchema schema, String sql) throws Exception {
        var reference = NormalSqlCompiler.getNormalSqlBindable(
                sql.replace("%s", REFERENCE), schema, Consts.DEFAULT_SCHEMA_NAME);
        List<Object[]> expected = reference.bind(new ExecuteContextImpl(schema)).toList();
        new SqlTestCase(sql.replace("%s", ITEMS), expected).setDebugOutput(false).test(schema);
    }

    /** Same selections for text and vector lookups, with one independent Top K per row. */
    public static void addProductRequests(CalciteSchema schema) {
        var vector = List.of(1f, 0f, 0f, 0f);
        var fields = List.of(
                new FieldSchema("rid", "BIGINT"), new FieldSchema("category_ids", "ARRAY<BIGINT>"),
                new FieldSchema("min_price", "BIGINT"), new FieldSchema("max_price", "BIGINT"),
                new FieldSchema("enabled", "BOOLEAN"), new FieldSchema("embedding", "ARRAY<FLOAT>"));
        addTable(schema, "product_requests", fields, List.of(
                // Single, multiple, empty, NULL, missing and duplicate categories.
                new Object[]{1L, List.of(7L), null, null, true, vector},
                new Object[]{2L, List.of(7L, 9L), null, null, false, vector},
                new Object[]{3L, List.of(), null, null, null, vector},
                new Object[]{4L, null, null, null, null, vector},
                new Object[]{5L, List.of(999L), null, null, null, vector},
                new Object[]{6L, List.of(7L, 7L, 9L), null, null, null, vector},
                // Request 3 also serves as the baseline with all price and category filters off.
                new Object[]{7L, List.of(8L), null, null, null, vector},
                new Object[]{8L, List.of(), 200L, null, null, vector},
                new Object[]{9L, List.of(8L), 200L, null, null, vector},
                new Object[]{10L, List.of(), null, 200L, null, vector},
                new Object[]{11L, List.of(), 200L, 300L, null, vector},
                new Object[]{12L, List.of(7L, 9L), 300L, 300L, null, vector}));

        addTable(schema, "search_inputs", List.of(
                new FieldSchema("rid", "BIGINT"), new FieldSchema("category_id", "BIGINT"),
                new FieldSchema("min_price", "BIGINT"), new FieldSchema("now_ms", "BIGINT"),
                new FieldSchema("days", "BIGINT"), new FieldSchema("lang", "VARCHAR"),
                new FieldSchema("words", "VARCHAR"), new FieldSchema("embedding", "ARRAY<FLOAT>")), List.of(
                new Object[]{1L, 0L, 0L, 86400100L, 1L, "", " RED FOX ", vector},
                new Object[]{2L, 7L, 90L, 86400200L, 1L, " EN ", "Red Fox", vector},
                new Object[]{3L, 9L, -1L, 100L, 0L, " FR ", " Blue ", vector},
                // With category disabled, isolate the inclusive price (300) and publication (102) bounds.
                new Object[]{4L, 0L, 140L, 86400100L, 1L, " EN ", "Red Fox", vector},
                new Object[]{5L, 0L, 0L, 172800102L, 2L, " FR ", "Red Fox", vector}));
    }

    private static void addTable(CalciteSchema schema, String name, List<FieldSchema> fields, List<Object[]> rows) {
        Table table = new CacheTable(name, Linq4j.asEnumerable(rows),
                DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), fields).getFieldList());
        schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false).add(name, table);
    }
}
