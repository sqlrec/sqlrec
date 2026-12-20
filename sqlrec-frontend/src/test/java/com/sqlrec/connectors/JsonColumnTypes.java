package com.sqlrec.connectors;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** Shared values for connectors that adapt numerics, strings and collections. */
public final class JsonColumnTypes {
    public static final long LARGE_KEY = 9_007_199_254_740_993L;
    public static final List<FieldSchema> FIELDS = List.of(
            new FieldSchema("id", "BIGINT"),
            new FieldSchema("tiny_value", "TINYINT"),
            new FieldSchema("small_value", "SMALLINT"),
            new FieldSchema("int_value", "INTEGER"),
            new FieldSchema("float_value", "FLOAT"),
            new FieldSchema("double_value", "DOUBLE"),
            new FieldSchema("amount", "DECIMAL(18, 4)"),
            new FieldSchema("active", "BOOLEAN"),
            new FieldSchema("code", "CHAR(2)"),
            new FieldSchema("label", "VARCHAR"),
            new FieldSchema("tiny_values", "ARRAY<TINYINT>"),
            new FieldSchema("small_values", "ARRAY<SMALLINT>"),
            new FieldSchema("int_values", "ARRAY<INTEGER>"),
            new FieldSchema("long_values", "ARRAY<BIGINT>"),
            new FieldSchema("float_values", "ARRAY<FLOAT>"),
            new FieldSchema("double_values", "ARRAY<DOUBLE>"),
            new FieldSchema("amounts", "ARRAY<DECIMAL(18, 4)>"),
            new FieldSchema("flags", "ARRAY<BOOLEAN>"),
            new FieldSchema("codes", "ARRAY<CHAR(2)>"),
            new FieldSchema("labels", "ARRAY<VARCHAR>"),
            new FieldSchema("matrix", "ARRAY<ARRAY<INTEGER>>"),
            new FieldSchema("counts", "MAP<VARCHAR, ARRAY<BIGINT>>"),
            new FieldSchema("buckets", "ARRAY<MAP<VARCHAR, BIGINT>>"));

    public static final String JSON = """
            [
              {
                "id": 9007199254740993,
                "tiny_value": -128, "small_value": 32767, "int_value": -2147483648,
                "float_value": 1.25, "double_value": -2.5, "amount": 12345678901234.1250,
                "active": true, "code": "AB", "label": "电影",
                "tiny_values": [-128, 127], "small_values": [-32768, 32767],
                "int_values": [-2147483648, 2147483647], "long_values": [9007199254740993, -7],
                "float_values": [-0.5, 1.25], "double_values": [3.125, -2.5],
                "amounts": [12345678901234.1250, -0.0001], "flags": [true, false],
                "codes": ["CD", "EF"], "labels": ["电影", ""],
                "matrix": [[1, null], [], null], "counts": {"hits": [9007199254740993, -7]},
                "buckets": [{"hits": 9007199254740993}, {}]
              },
              {
                "id": 2, "active": false, "label": "",
                "int_values": [], "flags": [null, true], "matrix": [], "counts": {}
              }
            ]
            """;

    private JsonColumnTypes() {
    }

    public static List<Object[]> rows() {
        return List.of(
                new Object[]{LARGE_KEY, (byte) -128, (short) 32767, Integer.MIN_VALUE,
                        1.25d, -2.5d, new BigDecimal("12345678901234.1250"), true, "AB", "电影",
                        List.of((byte) -128, (byte) 127), List.of(Short.MIN_VALUE, Short.MAX_VALUE),
                        List.of(Integer.MIN_VALUE, Integer.MAX_VALUE), List.of(LARGE_KEY, -7L),
                        List.of(-0.5d, 1.25d), List.of(3.125d, -2.5d),
                        List.of(new BigDecimal("12345678901234.1250"), new BigDecimal("-0.0001")),
                        List.of(true, false), List.of("CD", "EF"), List.of("电影", ""),
                        Arrays.asList(Arrays.asList(1, null), List.of(), null), Map.of("hits", List.of(LARGE_KEY, -7L)),
                        List.of(Map.of("hits", LARGE_KEY), Map.of())},
                new Object[]{2L, null, null, null, null, null, null, false, null, "",
                        null, null, List.of(), null, null, null, null, Arrays.asList(null, true),
                        null, null, List.of(), Map.of(), null});
    }

    public static CacheTable inputTable() {
        return new CacheTable("typed_input", Linq4j.asEnumerable(rows()),
                DataTypeUtils.getRelDataType(new JavaTypeFactoryImpl(), FIELDS).getFieldList());
    }
}
