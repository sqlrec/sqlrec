package com.sqlrec.udf.table;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class WindowDiversifyTest {
    @Test
    public void columnLookupIgnoresCase() {
        CacheTable input = createTable(new Object[][]{{1, "A"}, {2, "B"}});
        List<Object[]> rows = collectRows(new WindowDiversify().evaluate(input, "CaTeGoRy", 3, 2, 2));
        assertEquals(2, rows.size());
        assertArrayEquals(new Object[]{1, "A"}, rows.get(0));
        assertArrayEquals(new Object[]{2, "B"}, rows.get(1));
    }


    @Test
    public void testBasicWindowDiversify() {
        // Items with category "A" and "B", window size 3, max 2 per category in window
        CacheTable input = createTable(new Object[][]{
                {1, "A"}, {2, "A"}, {3, "A"}, {4, "B"}, {5, "B"}, {6, "B"}
        });

        WindowDiversify function = new WindowDiversify();
        CacheTable output = function.evaluate(input, "category", 3, 2, 6);

        List<Object[]> result = collectRows(output);
        // The first two A's fit. The third must wait until a B enters the window.
        assertEquals(List.of(1, 2, 4, 3, 5, 6), result.stream().map(row -> row[0]).toList());
    }

    @Test
    public void ignoresNullElementsInCategoryArrays() {
        var fields = List.of(DataTypeUtils.getRelDataTypeField("id", 0, "INT"),
                DataTypeUtils.getRelDataTypeField("category", 1, "ARRAY<STRING>"));
        CacheTable input = CacheTable.fromRows("test", List.of(
                new Object[]{1, Arrays.asList("A", null)},
                new Object[]{2, List.of("A")},
                new Object[]{3, Arrays.asList("B", null)}), fields);

        var result = collectRows(new WindowDiversify().evaluate(input, "category", 2, 1, 3));
        assertEquals(List.of(1, 3, 2), result.stream().map(row -> row[0]).toList());
    }

    @Test
    public void testMaxReturnRecordLimitsOutput() {
        CacheTable input = createTable(new Object[][]{
                {1, "A"}, {2, "B"}, {3, "C"}, {4, "A"}, {5, "B"}, {6, "C"}
        });

        WindowDiversify function = new WindowDiversify();
        CacheTable output = function.evaluate(input, "category", 3, 2, 3);

        List<Object[]> result = collectRows(output);
        assertEquals(3, result.size());
    }

    @Test
    public void testOneOccurrenceAllowedInEachSlidingWindow() {
        CacheTable input = createTable(new Object[][]{
                {1, "A"}, {2, "A"}, {3, "B"}, {4, "B"}, {5, "C"}, {6, "C"}
        });

        List<Object[]> result = collectRows(new WindowDiversify().evaluate(input, "category", 3, 1, 6));

        assertEquals(List.of(1, 3, 5, 2, 4, 6), result.stream().map(row -> row[0]).toList());
    }

    @Test
    public void testInclusiveLimitAtMaximumInteger() {
        CacheTable input = createTable(new Object[][]{{1, "A"}, {2, "A"}, {3, "B"}});

        List<Object[]> result = collectRows(
                new WindowDiversify().evaluate(input, "category", 2, Integer.MAX_VALUE, 2));

        assertEquals(List.of(1, 2), result.stream().map(row -> row[0]).toList());
    }

    @Test
    public void testCategoryColumnNotFound() {
        CacheTable input = createTable(new Object[][]{{1, "A"}});
        WindowDiversify function = new WindowDiversify();
        assertThrows(IllegalArgumentException.class, () -> {
            function.evaluate(input, "nonexistent", 3, 2, 10);
        });
    }

    @Test
    public void testEmptyInput() {
        CacheTable input = createTable(new Object[][]{});
        WindowDiversify function = new WindowDiversify();
        CacheTable output = function.evaluate(input, "category", 3, 2, 10);

        List<Object[]> result = collectRows(output);
        assertEquals(0, result.size());
    }

    @Test
    public void testSingleItem() {
        CacheTable input = createTable(new Object[][]{{1, "A"}});
        WindowDiversify function = new WindowDiversify();
        CacheTable output = function.evaluate(input, "category", 3, 2, 10);

        List<Object[]> result = collectRows(output);
        assertEquals(1, result.size());
        assertEquals(1, result.get(0)[0]);
    }

    @Test
    public void testPreservesSchema() {
        CacheTable input = createTable(new Object[][]{{1, "A"}, {2, "B"}});
        WindowDiversify function = new WindowDiversify();
        CacheTable output = function.evaluate(input, "category", 3, 2, 10);

        assertEquals(input.getDataFields(), output.getDataFields());
    }

    private CacheTable createTable(Object[][] data) {
        List<Object[]> rows = new ArrayList<>();
        for (Object[] row : data) {
            rows.add(row);
        }
        return new CacheTable("test", Linq4j.asEnumerable(rows), createDataFields());
    }

    private List<RelDataTypeField> createDataFields() {
        List<RelDataTypeField> fields = new ArrayList<>();
        fields.add(DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.INTEGER));
        fields.add(DataTypeUtils.getRelDataTypeField("category", 1, SqlTypeName.VARCHAR));
        return fields;
    }

    private List<Object[]> collectRows(CacheTable table) {
        List<Object[]> result = new ArrayList<>();
        table.scan(null).forEach(result::add);
        return result;
    }
}
