package com.sqlrec.frontend.utils;

import com.sqlrec.common.internal.utils.CalciteValueUtils;
import org.apache.calcite.avatica.util.DateTimeUtils;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.TimestampString;
import org.apache.hadoop.hive.common.type.TimestampTZ;

import java.lang.reflect.Array;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.IntStream;

public final class ResultValueFormatter {
    private static final ZoneId UTC = ZoneId.of("UTC");
    private static final DateTimeFormatter TIMESTAMP_TEXT = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .toFormatter(Locale.ROOT);

    private enum Format { REST, CLI, THRIFT }

    private ResultValueFormatter() {
    }

    static String formatTimestamp(Object value) {
        if (value instanceof Number millis) {
            // Calcite encodes the wall-clock value as epoch milliseconds.
            return TimestampString.fromMillisSinceEpoch(millis.longValue()).toString();
        }
        LocalDateTime timestamp = value instanceof Timestamp jdbcTimestamp
                ? jdbcTimestamp.toLocalDateTime()
                : LocalDateTime.parse(value.toString().replace(' ', 'T'));
        return TIMESTAMP_TEXT.format(timestamp);
    }

    static String formatTimestampInstant(Object value) {
        long millis = (Long) CalciteValueUtils.toCalcite(value, SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
        return new TimestampTZ(Instant.ofEpochMilli(millis).atZone(UTC)).toString();
    }

    static String formatTime(Object value) {
        int millis = (Integer) CalciteValueUtils.toCalcite(value, SqlTypeName.TIME);
        return DateTimeUtils.unixTimeToString(millis, millis % 1_000 == 0 ? 0 : 3);
    }

    static Object forRest(Object value, RelDataType type) {
        return format(value, type, Format.REST);
    }

    public static Object forCli(Object value, RelDataType type) {
        return format(value, type, Format.CLI);
    }

    static Object forThrift(Object value, RelDataType type) {
        return format(value, type, Format.THRIFT);
    }

    private static Object format(Object value, RelDataType type, Format format) {
        if (value == null || type == null) {
            return value;
        }
        switch (type.getSqlTypeName()) {
            case TIMESTAMP:
                String timestamp = formatTimestamp(value);
                // Hive JDBC renders whole seconds with .0 after decoding the Thrift timestamp text.
                return format != Format.THRIFT && timestamp.indexOf('.') < 0 ? timestamp + ".0" : timestamp;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return formatTimestampInstant(value);
            case DATE:
                if (format == Format.CLI) {
                    return value;
                }
                return value instanceof Number days
                        ? DateTimeUtils.unixDateToString(days.intValue()) : value.toString();
            case TIME:
                if (format == Format.CLI) {
                    return value;
                }
                return format == Format.THRIFT || value instanceof Number ? formatTime(value) : value.toString();
            case ARRAY:
                if (value instanceof List<?> elements) {
                    return elements.stream()
                            .map(element -> format(element, type.getComponentType(), format)).toList();
                }
                if (format == Format.THRIFT && value.getClass().isArray()) {
                    return IntStream.range(0, Array.getLength(value))
                            .mapToObj(index -> format(Array.get(value, index), type.getComponentType(), format)).toList();
                }
                return value;
            case MAP:
                if (value instanceof Map<?, ?> entries) {
                    Map<Object, Object> formatted = new LinkedHashMap<>();
                    entries.forEach((key, element) -> formatted.put(
                            format(key, type.getKeyType(), format),
                            format(element, type.getValueType(), format)));
                    return formatted;
                }
                return value;
            default:
                return value;
        }
    }
}
