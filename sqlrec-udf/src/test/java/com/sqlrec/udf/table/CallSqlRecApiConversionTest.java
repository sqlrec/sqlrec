package com.sqlrec.udf.table;

import com.sqlrec.common.rest.ExecuteData;
import com.sqlrec.common.runtime.ReadonlyContext;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.common.internal.utils.JsonUtils;
import com.sqlrec.common.internal.utils.RowTransformUtils;
import org.apache.calcite.linq4j.Linq4j;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CallSqlRecApiConversionTest {
    @Test
    void adaptsNestedArraysWithoutLosingEmptyArraysOrBigintPrecision() {
        var output = evaluateApiResponse("{\"data\":[{\"matrix\":[[]]},{\"matrix\":[[],[7]]},"
                + "{\"matrix\":[[9007199254740993],[2.5]]}]}");
        var rows = convertMatrix(output, "ARRAY<ARRAY<BIGINT>>");

        assertArrayEquals(new Object[]{List.of(List.of())}, rows.get(0));
        assertArrayEquals(new Object[]{List.of(List.of(), List.of(7L))}, rows.get(1));
        assertArrayEquals(new Object[]{List.of(List.of(9007199254740993L), List.of(2L))}, rows.get(2));

        var empty = evaluateApiResponse("{\"data\":[{\"matrix\":[[]]}]}");
        assertArrayEquals(new Object[]{List.of(List.of())},
                convertMatrix(empty, "ARRAY<ARRAY<BIGINT NOT NULL>>").get(0));

        var cube = evaluateApiResponse("{\"data\":[{\"matrix\":[[[]],[[7]]]}]}");
        assertArrayEquals(new Object[]{List.of(List.of(List.of()), List.of(List.of(7L)))},
                convertMatrix(cube, "ARRAY<ARRAY<ARRAY<BIGINT>>>").get(0));
    }

    @Test
    void preservesOriginalNestedJsonForVarcharFields() {
        var output = evaluateApiResponse("{\"data\":[{\"matrix\":[[1],[2.5]]}]}");

        assertArrayEquals(new Object[]{"[[1],[2.5]]"}, output.scan(null).single());
        assertArrayEquals(new Object[]{"[[1],[2.5]]"}, convertMatrix(output, "VARCHAR").get(0));
        assertThrows(RuntimeException.class, () -> convertMatrix(output, "ARRAY<VARCHAR>"));
    }

    @Test
    void rejectsMixedArrayShapesAndJsonTextAsNestedArrays() {
        for (String value : List.of("[[1],2]", "\"[[1]]\"")) {
            var output = evaluateApiResponse("{\"data\":[{\"matrix\":" + value + "}]}");
            assertThrows(RuntimeException.class, () -> convertMatrix(output, "ARRAY<ARRAY<BIGINT>>"), value);
        }
        var mixed = evaluateApiResponse("{\"data\":[{\"matrix\":[[[1],2]]}]}");
        assertThrows(RuntimeException.class, () -> convertMatrix(mixed, "ARRAY<ARRAY<ARRAY<BIGINT>>>"));
    }

    @Test
    void enforcesDeclaredNullabilityForNestedArrayElements() {
        var output = evaluateApiResponse("{\"data\":[{\"matrix\":[[null]]}]}");

        assertArrayEquals(new Object[]{List.of(Collections.singletonList(null))},
                convertMatrix(output, "ARRAY<ARRAY<BIGINT>>").get(0));
        assertThrows(IllegalArgumentException.class, () -> convertMatrix(output, "ARRAY<ARRAY<BIGINT NOT NULL>>"));
    }

    private static CacheTable evaluateApiResponse(String json) {
        var response = JsonUtils.fromJson(json, ExecuteData.class);
        var function = new CallSqlRecApiFunction((url, data, params) -> response);
        var input = new CacheTable("input", Linq4j.emptyEnumerable(), List.of());
        return function.evaluate(mock(ReadonlyContext.class), "http://unused.invalid", input);
    }

    private static List<Object[]> convertMatrix(CacheTable output, String targetType) {
        var fields = List.of(DataTypeUtils.getRelDataTypeField("matrix", 0, targetType));
        return RowTransformUtils.adaptRowsToSchema(output.scan(null), fields, output.getDataFields());
    }

    @Test
    void adaptsEmptyApiResultsToDeclaredFields() {
        ReadonlyContext context = mock(ReadonlyContext.class);
        var response = new ExecuteData();
        var function = new CallSqlRecApiFunction((url, data, params) -> response);
        var input = new CacheTable("input", Linq4j.emptyEnumerable(), List.of());
        var fields = List.of(DataTypeUtils.getRelDataTypeField("xs", 0, "ARRAY<BIGINT>"));

        response.setData(List.of());
        var empty = function.evaluate(context, "http://unused.invalid", input);
        assertEquals(List.of(), RowTransformUtils.adaptRowsToSchema(empty.scan(null), fields, empty.getDataFields()));

        response.setData(List.of(Map.of("XS", List.of()), Map.of("XS", Collections.singletonList(null))));
        var arrays = function.evaluate(context, "http://unused.invalid", input);
        var rows = RowTransformUtils.adaptRowsToSchema(arrays.scan(null), fields, arrays.getDataFields());
        assertArrayEquals(new Object[]{List.of()}, rows.get(0));
        assertArrayEquals(new Object[]{Collections.singletonList(null)}, rows.get(1));

        response.setData(List.of(Map.of("xs", "[]")));
        var text = function.evaluate(context, "http://unused.invalid", input);
        assertThrows(RuntimeException.class,
                () -> RowTransformUtils.adaptRowsToSchema(text.scan(null), fields, text.getDataFields()));
    }

    @Test
    void missingDataAndExplicitErrorsStillFail() {
        ReadonlyContext context = mock(ReadonlyContext.class);
        var response = new ExecuteData();
        var function = new CallSqlRecApiFunction((url, data, params) -> response);
        var input = new CacheTable("input", Linq4j.emptyEnumerable(), List.of());

        assertEquals("remote sqlrec api call failed: remote api response is missing data",
                assertThrows(RuntimeException.class, () -> function.evaluate(context, "http://unused.invalid", input)).getMessage());

        response.setData(List.of());
        response.setMsg("upstream error");
        assertEquals("remote sqlrec api call failed: upstream error",
                assertThrows(RuntimeException.class, () -> function.evaluate(context, "http://unused.invalid", input)).getMessage());
    }

    @Test
    void inferredApiValuesUseTheSameNullOnFailedConversionPolicy() {
        ReadonlyContext context = mock(ReadonlyContext.class);
        when(context.getVariables()).thenReturn(Map.of());
        ExecuteData response = new ExecuteData();
        response.setData(List.of(Map.of("score", 1L, "xs", List.of(1L), "flag", true,
                        "text", Map.of("html", "<tag>")),
                Map.of("score", 0.75d, "xs", List.of(0.5d, "bad"), "flag", "false"),
                Map.of("score", "bad", "xs", List.of(), "flag", "bad"),
                Map.of("score", 1.0d, "xs", new double[]{0.25d, 0.5d}, "flag", false)));
        CallSqlRecApiFunction function = new CallSqlRecApiFunction((url, data, params) -> response);
        CacheTable input = new CacheTable("input", Linq4j.singletonEnumerable(new Object[]{1L}),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT")));

        CacheTable output = function.evaluate(context, "http://unused.invalid", input);
        var rows = output.scan(null).toList();
        int score = DataTypeUtils.findFieldIndex(output.getDataFields(), "score");
        int xs = DataTypeUtils.findFieldIndex(output.getDataFields(), "xs");
        int flag = DataTypeUtils.findFieldIndex(output.getDataFields(), "flag");
        int text = DataTypeUtils.findFieldIndex(output.getDataFields(), "text");
        assertEquals("{\"html\":\"<tag>\"}", rows.get(0)[text]);
        assertEquals(1.0d, rows.get(0)[score]);
        assertEquals(0.75d, rows.get(1)[score]);
        assertNull(rows.get(2)[score]);
        assertEquals(Arrays.asList(0.5d, null), rows.get(1)[xs]);
        assertEquals(List.of(), rows.get(2)[xs]);
        assertEquals(List.of(0.25d, 0.5d), rows.get(3)[xs]);
        assertEquals(false, rows.get(1)[flag]);
        assertEquals(false, rows.get(2)[flag]);
    }

    @Test
    void keepsColumnsMissingFromTheFirstApiRow() {
        ReadonlyContext context = mock(ReadonlyContext.class);
        var fields = List.of(DataTypeUtils.getRelDataTypeField("id", 0, "BIGINT"),
                DataTypeUtils.getRelDataTypeField("score", 1, "BIGINT"));
        ExecuteData response = new ExecuteData();
        response.setData(RowTransformUtils.convertToMapList(
                List.of(new Object[]{1L, null}, new Object[]{2L, 99L}), fields));
        var function = new CallSqlRecApiFunction((url, data, params) -> response);
        var input = new CacheTable("input", Linq4j.emptyEnumerable(), fields);

        CacheTable output = function.evaluate(context, "http://unused.invalid", input);
        var rows = output.scan(null).toList();

        assertEquals(1, DataTypeUtils.findFieldIndex(output.getDataFields(), "score"));
        assertArrayEquals(new Object[]{1L, null}, rows.get(0));
        assertArrayEquals(new Object[]{2L, 99L}, rows.get(1));
    }
}
