package com.sqlrec.common.utils;

import com.sqlrec.common.schema.CacheTable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Converts scalar values and rows for use with Calcite. */
public final class RowTransformUtils {
    private RowTransformUtils() {
    }

    /** Materialize a cache table exactly once, treating a null enumerable as no rows. */
    public static List<Object[]> materializeRows(CacheTable table) {
        Enumerable<Object[]> enumerable = table.scan(null);
        return enumerable == null ? new ArrayList<>() : enumerable.toList();
    }

    /** Materializes once, retaining row arrays and wrapping scalar values as single-column rows. */
    public static List<Object[]> materializeArrayRows(Enumerable<?> source) {
        List<Object[]> rows = new ArrayList<>();
        try (var enumerator = source.enumerator()) {
            while (enumerator.moveNext()) {
                Object value = enumerator.current();
                rows.add(value instanceof Object[] ? (Object[]) value : new Object[]{value});
            }
        }
        return rows;
    }

    public static List<Map<String, Object>> convertToMapList(Iterable<Object[]> results, List<RelDataTypeField> fields) {
        return convertToMapList(results, fields, false);
    }

    public static List<Map<String, Object>> convertToMapList(
            Iterable<Object[]> results, List<RelDataTypeField> fields, boolean includeNulls
    ) {
        return convertToMapList(results, fields, includeNulls, (value, type) -> value);
    }

    public static List<Map<String, Object>> convertToMapList(
            Iterable<Object[]> results, List<RelDataTypeField> fields, boolean includeNulls,
            BiFunction<Object, RelDataType, Object> formatValue
    ) {
        return mapRows(results, row -> {
            Map<String, Object> map = new LinkedHashMap<>(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                RelDataTypeField field = fields.get(i);
                if (row.length > i && (includeNulls || row[i] != null)) {
                    map.put(field.getName(), row[i] == null ? null : formatValue.apply(row[i], field.getType()));
                }
            }
            return map;
        });
    }

    public static Enumerable<Object[]> convertDataToEnumerable(
            List<Map<String, Object>> data,
            List<RelDataTypeField> dataFields
    ) {
        List<Object[]> list = new ArrayList<>();
        for (Map<String, Object> map : data) {
            if (map == null) {
                throw new IllegalArgumentException("Input row " + list.size() + " must be an object");
            }
            try {
                list.add(projectRow(dataFields,
                        field -> convertValue(map.get(field.getName()), field.getType())));
            } catch (DateTimeException | ArithmeticException e) {
                throw new IllegalArgumentException("Invalid value in input row " + list.size() + ": " + e.getMessage(), e);
            }
        }

        return Linq4j.asEnumerable(list);
    }

    public static Enumerable<Object[]> getMsgEnumerable(String msg) {
        if (msg == null) {
            return null;
        }
        return Linq4j.asEnumerable(Collections.singletonList(new String[]{msg}));
    }

    public static Enumerable<Object[]> convertListToEnumerable(List<String> list) {
        if (list == null) {
            return null;
        }
        return Linq4j.asEnumerable(list.stream().map(o -> new String[]{o}).collect(Collectors.toList()));
    }

    public static <T> Enumerable<Object[]> convertListToArrayToEnumerable(List<List<T>> list) {
        if (list == null) {
            return null;
        }
        return Linq4j.asEnumerable(list.stream().map(List::toArray).collect(Collectors.toList()));
    }

    /** Projects named values in the supplied schema order, preserving missing values as null. */
    public static <F> Object[] projectRow(List<F> fields, Function<F, Object> valueReader) {
        Object[] row = new Object[fields.size()];
        for (int i = 0; i < fields.size(); i++) {
            row[i] = valueReader.apply(fields.get(i));
        }
        return row;
    }

    /** Copies the input into an Object[] with one additional value. */
    public static Object[] appendValue(Object[] row, Object value) {
        Object[] result = Arrays.copyOf(row, row.length + 1, Object[].class);
        result[row.length] = value;
        return result;
    }

    /** Groups rows by a column value, keeping every row in encounter order within its group. */
    public static Map<Object, List<Object[]>> groupRowsByKey(Iterable<Object[]> rows, int keyIndex) {
        Map<Object, List<Object[]>> groups = new HashMap<>();
        for (Object[] row : rows) {
            addRowToGroup(groups, row, keyIndex);
        }
        return groups;
    }

    public static void addRowToGroup(Map<Object, List<Object[]>> groups, Object[] row, int keyIndex) {
        groups.computeIfAbsent(row[keyIndex], key -> new ArrayList<>()).add(row);
    }

    public static Set<Object> convertKeySet(Set<Object> keys, SqlTypeName target) {
        Set<Object> result = new HashSet<>(keys.size());
        keys.forEach(key -> result.add(convertScalar(key, target)));
        return result;
    }

    public static <V> Map<Object, V> convertMapKeys(Map<Object, V> source, SqlTypeName target) {
        Map<Object, V> result = new HashMap<>(source.size());
        source.forEach((key, value) -> result.put(convertScalar(key, target), value));
        return result;
    }

    /** Converts recognized scalar type names and passes through unknown and complex types. */
    public static Object convertScalar(Object value, String type) {
        if (value == null) {
            return null;
        }
        String name = type.toUpperCase(Locale.ROOT);
        switch (name) {
            case "INT":
                return convertScalar(value, SqlTypeName.INTEGER);
            case "NUMERIC":
                return convertScalar(value, SqlTypeName.DECIMAL);
            case "STRING":
            case "TEXT":
                return convertScalar(value, SqlTypeName.VARCHAR);
            default:
                return convertScalar(value, SqlTypeName.get(name));
        }
    }

    public static Object convertScalar(Object value, SqlTypeName target) {
        if (value == null || target == null) {
            return value;
        }
        switch (target) {
            case DATE:
            case TIME:
            case TIMESTAMP:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return CalciteValueUtils.toCalcite(value, target);
            case TINYINT:
                return convertNumber(value, target, Byte.class, Number::byteValue, Byte::valueOf);
            case SMALLINT:
                return convertNumber(value, target, Short.class, Number::shortValue, Short::valueOf);
            case INTEGER:
                return convertNumber(value, target, Integer.class, Number::intValue, Integer::valueOf);
            case BIGINT:
                return convertNumber(value, target, Long.class, Number::longValue, Long::valueOf);
            case REAL:
                return convertNumber(value, target, Float.class, Number::floatValue, Float::valueOf);
            // Calcite uses Double for SQL FLOAT and Float for REAL.
            case FLOAT:
            case DOUBLE:
                return convertNumber(value, target, Double.class, Number::doubleValue, Double::valueOf);
            case DECIMAL:
                return value instanceof BigDecimal ? value : new BigDecimal(value.toString());
            case BOOLEAN:
                return value instanceof Boolean ? value : Boolean.valueOf(value.toString());
            case VARCHAR:
            case CHAR:
                return value.toString();
            default:
                return value;
        }
    }

    private static Object convertNumber(Object value, SqlTypeName target, Class<? extends Number> targetClass,
                                        Function<Number, Number> convert, Function<String, Number> parse) {
        if (targetClass.isInstance(value)) {
            return value;
        }
        if (value instanceof Number) {
            return convert.apply((Number) value);
        }
        if (!(value instanceof String)) {
            throw new IllegalArgumentException(
                    "Cannot convert " + value.getClass().getName() + " to numeric type " + target);
        }
        try {
            return parse.apply((String) value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(
                    "Cannot parse '" + value + "' as " + target + " value", exception);
        }
    }

    /** Normalizes cells for Calcite in place, retaining null rows. */
    public static void convertRowTypes(List<Object[]> rows, List<RelDataTypeField> fields) {
        if (rows == null || fields == null) {
            return;
        }
        for (Object[] row : rows) {
            convertRowType(row, fields);
        }
    }

    /** Normalizes one row for Calcite in place. */
    public static void convertRowType(Object[] row, List<RelDataTypeField> fields) {
        if (row == null || fields == null) return;
        if (fields.size() > row.length) {
            throw new RuntimeException("convertRowTypes failed, row length is " + row.length
                    + ", fields size is " + fields.size());
        }
        for (int i = 0; i < fields.size(); i++) row[i] = convertValue(row[i], fields.get(i).getType());
    }

    /** Reorders and copies rows, allowing numeric conversions and conversion to string fields. */
    public static List<Object[]> adaptRowsToSchema(
            Iterable<Object[]> rows,
            List<RelDataTypeField> desired,
            List<RelDataTypeField> given
    ) {
        if (rows == null || desired == null || given == null) {
            throw new RuntimeException(
                    "adaptRowsToSchema failed, rows/desiredFields/givenFields must not be null");
        }
        // A zero-row result without a source schema can use the destination schema as-is.
        if (given.isEmpty() && !desired.isEmpty()) {
            try (var source = Linq4j.iterableEnumerator(rows)) {
                if (!source.moveNext()) {
                    return new ArrayList<>();
                }
            }
        }
        int[] mapping = mapping(desired, given);
        return mapRows(rows, row -> row == null ? null : adaptRow(row, desired, given, mapping));
    }

    private static <T> List<T> mapRows(Iterable<Object[]> rows, Function1<Object[], T> mapper) {
        Enumerable<Object[]> source = rows instanceof Enumerable<?>
                ? (Enumerable<Object[]>) rows : Linq4j.asEnumerable(rows);
        return source.select(mapper).toList();
    }

    private static int[] mapping(
            List<RelDataTypeField> desired,
            List<RelDataTypeField> given
    ) {
        Map<String, Integer> indexes = new HashMap<>();
        for (int i = 0; i < given.size(); i++) {
            indexes.put(given.get(i).getName().toLowerCase(Locale.ROOT), i);
        }
        int[] mapping = new int[desired.size()];
        for (int i = 0; i < desired.size(); i++) {
            RelDataTypeField desiredField = desired.get(i);
            Integer givenIndex = indexes.get(desiredField.getName().toLowerCase(Locale.ROOT));
            if (givenIndex == null) {
                throw new RuntimeException(
                        "adaptRowsToSchema failed, desired field not found in given fields: "
                                + desiredField.getName());
            }
            checkCompatible(desiredField, given.get(givenIndex));
            mapping[i] = givenIndex;
        }
        return mapping;
    }

    private static Object[] adaptRow(
            Object[] row,
            List<RelDataTypeField> desired,
            List<RelDataTypeField> given,
            int[] mapping
    ) {
        Object[] result = new Object[desired.size()];
        for (int i = 0; i < desired.size(); i++) {
            int sourceIndex = mapping[i];
            if (sourceIndex < row.length) {
                RelDataType target = desired.get(i).getType();
                var nestedArray = JsonRows.nestedArrayConversion(target, given.get(sourceIndex));
                result[i] = nestedArray == null ? convertValue(row[sourceIndex], target)
                        : nestedArray.decodeArray(row[sourceIndex], target);
            }
        }
        return result;
    }

    /** Recursively converts ARRAY elements and MAP keys/values without mutating the input. */
    public static Object convertValue(Object value, RelDataType target) {
        if (value == null) {
            return null;
        }
        if (target.getSqlTypeName() == SqlTypeName.MAP) {
            if (!(value instanceof Map)) {
                throw new IllegalArgumentException("Cannot convert " + value.getClass().getName()
                        + " to " + target + ": expected a Map");
            }
            Map<Object, Object> converted = new LinkedHashMap<>();
            ((Map<?, ?>) value).forEach((key, entry) -> {
                Object convertedKey = convertValue(key, target.getKeyType());
                if (converted.containsKey(convertedKey)) {
                    throw new IllegalArgumentException("Duplicate map key after conversion: " + convertedKey);
                }
                converted.put(convertedKey, convertValue(entry, target.getValueType()));
            });
            return converted;
        }
        if (target.getSqlTypeName() != SqlTypeName.ARRAY) {
            return convertScalar(value, target.getSqlTypeName());
        }
        RelDataType elementType = target.getComponentType();
        List<Object> converted;
        if (value instanceof List) {
            List<?> elements = (List<?>) value;
            converted = new ArrayList<>(elements.size());
            for (Object element : elements) {
                converted.add(convertValue(element, elementType));
            }
        } else if (value.getClass().isArray()) {
            int length = Array.getLength(value);
            converted = new ArrayList<>(length);
            for (int i = 0; i < length; i++) {
                converted.add(convertValue(Array.get(value, i), elementType));
            }
        } else {
            throw new IllegalArgumentException("Cannot convert " + value.getClass().getName()
                    + " to " + target + ": expected a List or Java array");
        }
        return converted;
    }

    private static void checkCompatible(RelDataTypeField desired, RelDataTypeField given) {
        var nestedArray = JsonRows.nestedArrayConversion(desired.getType(), given);
        RelDataType sourceType = nestedArray == null ? given.getType() : nestedArray.arrayType;
        if (DataTypeUtils.compatibleTypes(desired.getType(), sourceType, true)) {
            return;
        }
        throw new RuntimeException("adaptRowsToSchema failed, incompatible field type for '"
                + desired.getName() + "': desired " + desired.getType() + ", given " + sourceType);
    }
}
