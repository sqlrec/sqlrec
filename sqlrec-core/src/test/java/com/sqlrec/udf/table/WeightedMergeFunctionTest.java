package com.sqlrec.udf.table;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.udf.table.WeightedMergeFunction;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class WeightedMergeFunctionTest {

    @Test
    public void testNullAndNullStringAreDistinct() {
        CacheTable first = createTable(new Object[][]{{1, null}, {2, "null"}});
        CacheTable second = createTable(new Object[][]{{3, "null"}, {4, null}});

        CacheTable output = new WeightedMergeFunction().evaluate("name", "1,1", 10, first, second);

        List<Object[]> result = collectRows(output);
        assertEquals(2, result.size());
        assertArrayEquals(new Object[]{1, null}, result.get(0));
        assertArrayEquals(new Object[]{3, "null"}, result.get(1));
    }

    @Test
    public void testValidationReportsFirstFailureBeforeScanning() {
        CacheTable table = mock(CacheTable.class);
        when(table.getDataFields()).thenReturn(createTestDataFields());
        WeightedMergeFunction function = new WeightedMergeFunction();

        assertEquals("At least one table is required", assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("missing", null, null, (CacheTable[]) null)).getMessage());
        assertEquals("weights cannot be null or empty", assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("missing", null, null, table)).getMessage());
        assertEquals("limit cannot be null", assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("missing", "invalid", null, table)).getMessage());
        assertEquals("primaryKey field not found: missing", assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("missing", "invalid", 10, table)).getMessage());
        assertEquals("limit must be positive, got: 0", assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("id", "invalid", 0, table)).getMessage());
        assertEquals("Number of weights (2) must match number of tables (1)",
                assertThrows(IllegalArgumentException.class,
                        () -> function.evaluate("id", "invalid,1", 10, table)).getMessage());
        assertEquals("Invalid weight value: invalid", assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("id", "invalid", 10, table)).getMessage());
        assertEquals("Weight must be positive, got: 0", assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("id", "0", 10, table)).getMessage());
        verify(table, never()).scan(any());
    }

    @Test
    public void testBasicWeightedMerge() {
        // Table1: [1,A], [2,B], [3,C]
        // Table2: [4,D], [5,E], [6,F]
        // Weights: 2,1
        // Round1: T1 takes 2 (1,A;2,B), T2 takes 1 (4,D)
        // Round2: T1 takes 1 (3,C), T2 takes 1 (5,E)
        // Round3: T1 exhausted, T2 takes 1 (6,F)
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {2, "B"}, {3, "C"}});
        CacheTable t2 = createTable(new Object[][]{{4, "D"}, {5, "E"}, {6, "F"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("id", "2,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(6, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{2, "B"}, result.get(1));
        assertArrayEquals(new Object[]{4, "D"}, result.get(2));
        assertArrayEquals(new Object[]{3, "C"}, result.get(3));
        assertArrayEquals(new Object[]{5, "E"}, result.get(4));
        assertArrayEquals(new Object[]{6, "F"}, result.get(5));
    }

    @Test
    public void testDedup() {
        // Table1: [1,A], [2,B]
        // Table2: [3,C], [2,B2]  -- id=2 is duplicate, appears after T1's
        // Weights: 1,1
        // Round1: T1(1,A), T2(3,C)
        // Round2: T1(2,B), T2(2,B2) dup -> skip
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {2, "B"}});
        CacheTable t2 = createTable(new Object[][]{{3, "C"}, {2, "B2"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("id", "1,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(3, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{3, "C"}, result.get(1));
        assertArrayEquals(new Object[]{2, "B"}, result.get(2));
    }

    @Test
    public void testDedupDoesNotConsumeWeightQuota() {
        // Table1: [1,A], [2,B]
        // Table2: [1,A2], [3,C], [4,D]
        // Weights: 1,2 => T1 takes 1 (1,A); T2 should take 2 non-dup: skip 1,A2, take 3,C and 4,D
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {2, "B"}});
        CacheTable t2 = createTable(new Object[][]{{1, "A2"}, {3, "C"}, {4, "D"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("id", "1,2", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(4, result.size());
        // Round1: T1 takes 1 (1,A); T2 takes 2 non-dup: skip (1,A2), take (3,C), (4,D)
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{3, "C"}, result.get(1));
        assertArrayEquals(new Object[]{4, "D"}, result.get(2));
        // Round2: T1 takes 1 (2,B); T2 exhausted
        assertArrayEquals(new Object[]{2, "B"}, result.get(3));
    }

    @Test
    public void testLimit() {
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {2, "B"}, {3, "C"}});
        CacheTable t2 = createTable(new Object[][]{{4, "D"}, {5, "E"}, {6, "F"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("id", "1,1", 3, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(3, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{4, "D"}, result.get(1));
        assertArrayEquals(new Object[]{2, "B"}, result.get(2));
    }

    @Test
    public void testThreeTableMerge() {
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {4, "D"}});
        CacheTable t2 = createTable(new Object[][]{{2, "B"}, {5, "E"}});
        CacheTable t3 = createTable(new Object[][]{{3, "C"}, {6, "F"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("id", "1,1,1", 10, t1, t2, t3);

        List<Object[]> result = collectRows(output);
        assertEquals(6, result.size());
        // Round1: T1(1,A), T2(2,B), T3(3,C)
        assertEquals(1, result.get(0)[0]);
        assertEquals(2, result.get(1)[0]);
        assertEquals(3, result.get(2)[0]);
        // Round2: T1(4,D), T2(5,E), T3(6,F)
        assertEquals(4, result.get(3)[0]);
        assertEquals(5, result.get(4)[0]);
        assertEquals(6, result.get(5)[0]);
    }

    @Test
    public void testUnevenWeights() {
        // Weights 3,1: T1 takes 3 per round, T2 takes 1
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {2, "B"}, {3, "C"}, {4, "D"}});
        CacheTable t2 = createTable(new Object[][]{{5, "E"}, {6, "F"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("id", "3,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(6, result.size());
        // Round1: T1 takes 3, T2 takes 1
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{2, "B"}, result.get(1));
        assertArrayEquals(new Object[]{3, "C"}, result.get(2));
        assertArrayEquals(new Object[]{5, "E"}, result.get(3));
        // Round2: T1 takes 1, T2 takes 1
        assertArrayEquals(new Object[]{4, "D"}, result.get(4));
        assertArrayEquals(new Object[]{6, "F"}, result.get(5));
    }

    @Test
    public void testEmptyTable() {
        CacheTable t1 = createTable(new Object[][]{{1, "A"}});
        CacheTable t2 = createTable(new Object[][]{});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("id", "1,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(1, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
    }

    @Test
    void mergesColumnsThatDifferOnlyInNullability() {
        CacheTable nonNull = new CacheTable("non_null", Linq4j.singletonEnumerable(new Object[]{7L}),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.BIGINT)));
        CacheTable nullable = new CacheTable("nullable", Linq4j.singletonEnumerable(new Object[]{null}),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT")));
        WeightedMergeFunction function = new WeightedMergeFunction();

        var result = function.evaluate("id", "1,1", 10, nonNull, nullable);

        assertTrue(result.getDataFields().get(0).getType().isNullable());
        var rows = collectRows(result);
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{7L}, rows.get(0));
        assertArrayEquals(new Object[]{null}, rows.get(1));
        assertTrue(function.evaluate("id", "1,1", 10, nullable, nonNull)
                .getDataFields().get(0).getType().isNullable());
        assertFalse(nonNull.getDataFields().get(0).getType().isNullable());
    }

    @Test
    public void testSchemaMismatchColumnCount() {
        List<RelDataTypeField> fields2 = new ArrayList<>(createTestDataFields());
        fields2.add(DataTypeUtils.getRelDataTypeField("extra", 2, SqlTypeName.VARCHAR));

        List<Object[]> rows2 = new ArrayList<>();
        rows2.add(new Object[]{1, "A", "X"});
        CacheTable t1 = createTable(new Object[][]{{1, "A"}});
        CacheTable t2 = new CacheTable("t2", Linq4j.asEnumerable(rows2), fields2);

        WeightedMergeFunction function = new WeightedMergeFunction();
        var failure = assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("id", "1,1,1", 10, t1, t1, t2));
        assertEquals("Input table 3 (t2) has an incompatible schema: Column count mismatch: 2 vs 3",
                failure.getMessage());
    }

    @Test
    public void testSchemaMismatchColumnType() {
        List<RelDataTypeField> fields2 = new ArrayList<>();
        fields2.add(DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.INTEGER));
        fields2.add(DataTypeUtils.getRelDataTypeField("name", 1, SqlTypeName.INTEGER));

        List<Object[]> rows2 = new ArrayList<>();
        rows2.add(new Object[]{1, 1});
        CacheTable t1 = createTable(new Object[][]{{1, "A"}});
        CacheTable t2 = new CacheTable("t2", Linq4j.asEnumerable(rows2), fields2);

        WeightedMergeFunction function = new WeightedMergeFunction();
        var failure = assertThrows(IllegalArgumentException.class,
                () -> function.evaluate("id", "1,1", 10, t1, t2));
        assertTrue(failure.getMessage().contains("VARCHAR"));
        assertTrue(failure.getMessage().contains("INTEGER NOT NULL"));
    }

    @Test
    void rejectsReorderedColumnsWithIdenticalTypes() {
        var id = DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.INTEGER);
        var score = DataTypeUtils.getRelDataTypeField("score", 1, SqlTypeName.INTEGER);
        CacheTable first = new CacheTable("first", Linq4j.asEnumerable(List.<Object[]>of(new Object[]{1, 100})),
                List.of(id, score));
        CacheTable second = new CacheTable("second", Linq4j.asEnumerable(List.<Object[]>of(new Object[]{200, 2})),
                List.of(DataTypeUtils.getRelDataTypeField("score", 0, SqlTypeName.INTEGER),
                        DataTypeUtils.getRelDataTypeField("id", 1, SqlTypeName.INTEGER)));

        var failure = assertThrows(IllegalArgumentException.class,
                () -> new WeightedMergeFunction().evaluate("id", "1,1", 2, first, second));
        assertEquals("Input table 2 (second) has an incompatible schema: Column name mismatch at index 0: id vs score",
                failure.getMessage());
        assertEquals("Column name mismatch at index 0: id vs score", failure.getCause().getMessage());
    }

    @Test
    public void testInvalidPrimaryKey() {
        CacheTable t1 = createTable(new Object[][]{{1, "A"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        assertThrows(IllegalArgumentException.class, () -> {
            function.evaluate("nonexistent", "1", 10, t1);
        });
    }

    @Test
    public void testWeightCountMismatch() {
        CacheTable t1 = createTable(new Object[][]{{1, "A"}});
        CacheTable t2 = createTable(new Object[][]{{2, "B"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        assertThrows(IllegalArgumentException.class, () -> {
            function.evaluate("id", "1", 10, t1, t2);
        });
    }

    @Test
    public void testNullPrimaryKeyValue() {
        // T1: (null,A), (2,B)
        // T2: (null,C), (3,D)
        // Weights: 1,1
        // Round1: T1 takes 1 (null,A); T2 takes 1: skip (null,C) dup, take (3,D)
        // Round2: T1 takes 1 (2,B); T2 exhausted
        CacheTable t1 = createTable(new Object[][]{{null, "A"}, {2, "B"}});
        CacheTable t2 = createTable(new Object[][]{{null, "C"}, {3, "D"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("id", "1,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(3, result.size());
        assertArrayEquals(new Object[]{null, "A"}, result.get(0));
        assertArrayEquals(new Object[]{3, "D"}, result.get(1));
        assertArrayEquals(new Object[]{2, "B"}, result.get(2));
    }

    @Test
    public void testEmptyPrimaryKeyNoDedup() {
        // Empty primaryKey => no dedup, duplicate ids across tables are all kept
        // T1: [1,A], [2,B]
        // T2: [1,D], [3,E]   -- id=1 duplicates T1 but should be kept
        // Weights: 1,1
        // Round1: T1(1,A), T2(1,D)
        // Round2: T1(2,B), T2(3,E)
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {2, "B"}});
        CacheTable t2 = createTable(new Object[][]{{1, "D"}, {3, "E"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("", "1,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(4, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{1, "D"}, result.get(1));
        assertArrayEquals(new Object[]{2, "B"}, result.get(2));
        assertArrayEquals(new Object[]{3, "E"}, result.get(3));
    }

    @Test
    public void testNullPrimaryKeyNoDedup() {
        // null primaryKey behaves same as empty => no dedup
        CacheTable t1 = createTable(new Object[][]{{1, "A"}});
        CacheTable t2 = createTable(new Object[][]{{1, "B"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate(null, "1,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(2, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{1, "B"}, result.get(1));
    }

    @Test
    public void testEmptyPrimaryKeyWithLimit() {
        // No dedup + limit still truncates output
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {2, "B"}, {3, "C"}});
        CacheTable t2 = createTable(new Object[][]{{4, "D"}, {5, "E"}, {6, "F"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("", "1,1", 3, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(3, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{4, "D"}, result.get(1));
        assertArrayEquals(new Object[]{2, "B"}, result.get(2));
    }

    @Test
    public void testEmptyPrimaryKeyWeightSemantics() {
        // Weights still control per-round take count; no skipping on duplicate
        // T1: [1,A], [2,B], [3,C], [4,D]
        // T2: [1,E], [5,F]
        // Weights: 2,1
        // Round1: T1 takes 2 (1,A; 2,B), T2 takes 1 (1,E) -- NOT skipped
        // Round2: T1 takes 2 (3,C; 4,D), T2 takes 1 (5,F)
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {2, "B"}, {3, "C"}, {4, "D"}});
        CacheTable t2 = createTable(new Object[][]{{1, "E"}, {5, "F"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("", "2,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(6, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{2, "B"}, result.get(1));
        assertArrayEquals(new Object[]{1, "E"}, result.get(2));
        assertArrayEquals(new Object[]{3, "C"}, result.get(3));
        assertArrayEquals(new Object[]{4, "D"}, result.get(4));
        assertArrayEquals(new Object[]{5, "F"}, result.get(5));
    }

    @Test
    public void testEmptyPrimaryKeyDuplicateWithinSameTable() {
        // Duplicates within the same table are also kept when dedup is disabled
        // T1: [1,A], [1,A2], [2,B]
        // T2: [3,C]
        // Weights: 1,1
        // Round1: T1(1,A), T2(3,C)
        // Round2: T1(1,A2), T2 exhausted
        // Round3: T1(2,B), T2 exhausted
        CacheTable t1 = createTable(new Object[][]{{1, "A"}, {1, "A2"}, {2, "B"}});
        CacheTable t2 = createTable(new Object[][]{{3, "C"}});

        WeightedMergeFunction function = new WeightedMergeFunction();
        CacheTable output = function.evaluate("", "1,1", 10, t1, t2);

        List<Object[]> result = collectRows(output);
        assertEquals(4, result.size());
        assertArrayEquals(new Object[]{1, "A"}, result.get(0));
        assertArrayEquals(new Object[]{3, "C"}, result.get(1));
        assertArrayEquals(new Object[]{1, "A2"}, result.get(2));
        assertArrayEquals(new Object[]{2, "B"}, result.get(3));
    }

    private CacheTable createTable(Object[][] data) {
        List<Object[]> rows = new ArrayList<>();
        for (Object[] row : data) {
            rows.add(row);
        }
        return new CacheTable("test", Linq4j.asEnumerable(rows), createTestDataFields());
    }

    private List<RelDataTypeField> createTestDataFields() {
        List<RelDataTypeField> fields = new ArrayList<>();
        fields.add(DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.INTEGER));
        fields.add(DataTypeUtils.getRelDataTypeField("name", 1, SqlTypeName.VARCHAR));
        return fields;
    }

    private List<Object[]> collectRows(CacheTable table) {
        List<Object[]> result = new ArrayList<>();
        table.scan(null).forEach(result::add);
        return result;
    }
}
