package com.sqlrec.common.internal.utils;

import com.sqlrec.common.schema.FieldSchema;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class JsonRowInferenceTest {
    @Test
    void mixedNumericResponsesWidenAcrossRowsAndArrayElements() {
        List<RelDataTypeField> fields = JsonRows.inferFields(List.of(
                Map.of("score", 1L, "scores", List.of(1L)),
                Map.of("score", 0.75d, "scores", List.of(1L, 0.5d))));
        assertEquals(SqlTypeName.DOUBLE, fields.stream().filter(f -> f.getName().equals("score"))
                .findFirst().orElseThrow().getType().getSqlTypeName());
        assertEquals(SqlTypeName.DOUBLE, fields.stream().filter(f -> f.getName().equals("scores"))
                .findFirst().orElseThrow().getType().getComponentType().getSqlTypeName());
    }

    @Test
    void jsonArrayInferenceUsesLaterRowsAndRecognizesNestedArrays() {
        List<FieldSchema> fields = JsonRows.inferJsonFields(JsonRows.readObjects(
                "[{\"xs\":[],\"matrix\":[]},{\"xs\":[1,0.75],\"matrix\":[[1],[2.5]]}]"));
        assertEquals("ARRAY<DOUBLE>", fields.get(0).getType());
        assertEquals("ARRAY<ARRAY<DOUBLE>>", fields.get(1).getType());
    }

    @Test
    void jsonIntegersWithinLongRangeUseBigintIncludingNestedArrays() {
        List<FieldSchema> fields = JsonRows.inferJsonFields(JsonRows.readObjects(
                "[{\"id\":null,\"ids\":[],\"matrix\":[]},"
                        + "{\"id\":9007199254740993,\"ids\":[-9223372036854775808,9223372036854775807],"
                        + "\"matrix\":[[1],[2]]}]"));
        assertEquals(Arrays.asList("BIGINT", "ARRAY<BIGINT>", "ARRAY<ARRAY<BIGINT>>"),
                fields.stream().map(FieldSchema::getType).collect(Collectors.toList()));
    }

    @Test
    void jsonNumbersWidenAcrossRowsAndArraysRegardlessOfOrder() {
        for (String[] pair : new String[][]{{"1", "0.75"}, {"0.75", "1"}}) {
            List<FieldSchema> fields = JsonRows.inferJsonFields(JsonRows.readObjects(
                    "[{\"score\":" + pair[0] + ",\"scores\":[" + pair[0] + "],"
                            + "\"matrix\":[[" + pair[0] + "]]},"
                            + "{\"score\":" + pair[1] + ",\"scores\":[" + pair[1] + "],"
                            + "\"matrix\":[[" + pair[1] + "]]}]"));
            assertEquals(Arrays.asList("DOUBLE", "ARRAY<DOUBLE>", "ARRAY<ARRAY<DOUBLE>>"),
                    fields.stream().map(FieldSchema::getType).collect(Collectors.toList()));
        }
    }

    @Test
    void jsonFractionalExponentAndOutOfRangeNumbersUseDouble() {
        for (String number : List.of("1.0", "1e3", "-2E-3", "9223372036854775808", "-9223372036854775809")) {
            List<FieldSchema> fields = JsonRows.inferJsonFields(JsonRows.readObjects(
                    "[{\"value\":0,\"values\":[0]},{\"value\":" + number + ",\"values\":[" + number + "]}]"));
            assertEquals("DOUBLE", fields.get(0).getType(), number);
            assertEquals("ARRAY<DOUBLE>", fields.get(1).getType(), number);
        }
    }

    @Test
    void javaResponsesIncludeLaterKeysAndPreserveIntegralAndArrayPolicies() {
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("id", null);
        first.put("empty", Collections.emptyList());
        first.put("nested", Arrays.asList(null, Collections.singletonMap("id", 1), 2));
        first.put("values", Arrays.asList(null, 1, 2));
        Map<String, Object> second = new LinkedHashMap<>(first);
        second.put("id", 9007199254740993L);
        second.put("late", true);
        List<RelDataTypeField> fields = JsonRows.inferFields(Arrays.asList(first, second));
        assertEquals(Arrays.asList("id", "empty", "nested", "values", "late"),
                fields.stream().map(RelDataTypeField::getName).collect(Collectors.toList()));
        assertEquals(List.of(SqlTypeName.BIGINT, SqlTypeName.ARRAY, SqlTypeName.VARCHAR,
                        SqlTypeName.ARRAY, SqlTypeName.BOOLEAN),
                fields.stream().map(field -> field.getType().getSqlTypeName()).collect(Collectors.toList()));
        assertEquals(SqlTypeName.NULL, fields.get(1).getType().getComponentType().getSqlTypeName());
        assertEquals(SqlTypeName.BIGINT, fields.get(3).getType().getComponentType().getSqlTypeName());
    }

    @Test
    void infersNativeNestedArraysAcrossRowsAndKeepsTheirTextSchema() {
        var fields = JsonRows.inferFields(List.of(
                Map.of("matrix", Arrays.asList(null, List.of()), "cube", List.of(List.of(List.of()))),
                Map.of("matrix", List.of(List.of(7L)), "cube", List.of(List.of(List.of("value"))))));
        var matrix = JsonRows.nestedArrayConversion(DataTypeUtils.getRelDataType("ARRAY<ARRAY<BIGINT>>"),
                fields.stream().filter(field -> field.getName().equals("matrix")).findFirst().orElseThrow());
        var cube = JsonRows.nestedArrayConversion(DataTypeUtils.getRelDataType("ARRAY<ARRAY<ARRAY<VARCHAR>>>"),
                fields.stream().filter(field -> field.getName().equals("cube")).findFirst().orElseThrow());

        assertNotNull(matrix);
        assertNotNull(cube);
        assertEquals(SqlTypeName.VARCHAR, matrix.getType().getSqlTypeName());
        assertEquals(DataTypeUtils.getRelDataType("ARRAY<ARRAY<BIGINT>>"), matrix.arrayType);
        assertEquals(DataTypeUtils.getRelDataType("ARRAY<ARRAY<ARRAY<VARCHAR>>>"), cube.arrayType);
    }

    @Test
    void fallsBackToTextForMixedArrayShapesAndObjectElements() {
        var desired = DataTypeUtils.getRelDataType("ARRAY<ARRAY<BIGINT>>");
        List<List<Map<String, Object>>> cases = List.of(
                List.of(Map.of("value", List.of(List.of(1L), 2L))),
                List.of(Map.of("value", List.of(List.of(List.of(1L), 2L)))),
                List.of(Map.of("value", List.of(List.of(Map.of("id", 1L))))),
                List.of(Map.of("value", List.of(List.of(1L))), Map.of("value", "[[2]]")),
                List.of(Map.of("value", List.of()), Map.of("value", 2L)));
        for (var rows : cases) {
            var field = JsonRows.inferFields(rows).get(0);
            assertEquals(SqlTypeName.VARCHAR, field.getType().getSqlTypeName(), rows.toString());
            assertNull(JsonRows.nestedArrayConversion(desired, field), rows.toString());
        }
    }

    @Test
    void infersBigintForNativeIntegralWrappersAndSkipsNullArrayRows() {
        var fields = JsonRows.inferFields(List.of(Map.of("value", List.of((byte) 1, (short) 2, 3, 4L)),
                Collections.singletonMap("value", null)));
        assertEquals(DataTypeUtils.getRelDataType("ARRAY<BIGINT>"), fields.get(0).getType());
    }

    @Test
    void infersJsonTextForNullOrObjectColumnsAndSkipsUnrelatedValueShapes() {
        var fields = JsonRows.inferJsonFields(JsonRows.readObjects(
                "[{\"id\":1,\"samples\":[1],\"name\":\"x\",\"object\":{},\"unknown\":null},"
                        + "{\"id\":false,\"samples\":false}]"));
        assertEquals(List.of("BIGINT", "ARRAY<BIGINT>", "VARCHAR", "VARCHAR", "VARCHAR"),
                fields.stream().map(FieldSchema::getType).collect(Collectors.toList()));
    }

    @Test
    void jsonTablesUseAllKeysAndFirstPrimitiveArrayElements() {
        List<FieldSchema> fields = JsonRows.inferJsonFields(JsonRows.readObjects(
                "[{\"id\":1,\"empty\":[],\"nested\":[{},[1],null,2],\"flag\":null},{\"flag\":true,\"late\":false}]"));
        assertEquals(Arrays.asList("id", "empty", "nested", "flag", "late"),
                fields.stream().map(FieldSchema::getName).collect(Collectors.toList()));
        assertEquals(Arrays.asList("BIGINT", "ARRAY<VARCHAR>", "ARRAY<BIGINT>", "BOOLEAN", "BOOLEAN"),
                fields.stream().map(FieldSchema::getType).collect(Collectors.toList()));
    }

    @Test
    void returnsNoFieldsForEmptyInputAndInfersNullForExplicitAllNullColumns() {
        assertTrue(JsonRows.inferFields(null).isEmpty());
        assertTrue(JsonRows.inferFields(Collections.emptyList()).isEmpty());
        assertTrue(JsonRows.inferJsonFields(Collections.emptyList()).isEmpty());
        assertEquals(SqlTypeName.NULL, JsonRows.inferFields(
                Collections.singletonList(Collections.singletonMap("value", null)))
                .get(0).getType().getSqlTypeName());
    }
}
