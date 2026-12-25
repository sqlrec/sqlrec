package com.sqlrec.common.utils;

import org.apache.calcite.sql.type.SqlTypeName;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.regex.Pattern;

/**
 * Converts temporal values between Java and Calcite's enumerable representation.
 * DATE uses epoch days, TIME uses milliseconds since midnight, and timestamps use epoch
 * milliseconds. A local timestamp is interpreted at UTC. Other SQL types pass through unchanged.
 */
public final class CalciteValueUtils {
    private static final Pattern INTEGER_TEXT = Pattern.compile("-?[0-9]+");

    private CalciteValueUtils() {
    }

    public static boolean isTemporal(SqlTypeName type) {
        switch (type) {
            case DATE:
            case TIME:
            case TIMESTAMP:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return true;
            default:
                return false;
        }
    }

    public static Object toCalcite(Object value, SqlTypeName type) {
        if (value == null) {
            return null;
        }
        // JSON object keys and Redis string values represent numbers as text.
        if (value instanceof String && isTemporal(type) && INTEGER_TEXT.matcher((String) value).matches()) {
            value = Long.valueOf((String) value);
        }
        switch (type) {
            case DATE:
                return value instanceof Number ? ((Number) value).intValue()
                        : Math.toIntExact((value instanceof LocalDate ? (LocalDate) value
                                : LocalDate.parse(value.toString())).toEpochDay());
            case TIME:
                return value instanceof Number ? ((Number) value).intValue()
                        : (int) ((value instanceof LocalTime ? (LocalTime) value
                                : LocalTime.parse(value.toString())).toNanoOfDay() / 1_000_000);
            case TIMESTAMP:
                return value instanceof Number ? ((Number) value).longValue()
                        : (value instanceof LocalDateTime ? (LocalDateTime) value
                                : LocalDateTime.parse(value.toString().replace(' ', 'T')))
                                .toInstant(ZoneOffset.UTC).toEpochMilli();
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                if (value instanceof Number) {
                    return ((Number) value).longValue();
                }
                if (value instanceof OffsetDateTime) {
                    return ((OffsetDateTime) value).toInstant().toEpochMilli();
                }
                String timestamp = value.toString();
                if (timestamp.endsWith(" UTC")) {
                    timestamp = timestamp.substring(0, timestamp.length() - " UTC".length()) + "Z";
                }
                return OffsetDateTime.parse(timestamp.replace(' ', 'T')).toInstant().toEpochMilli();
            default:
                return value;
        }
    }

    public static Object toJava(Object value, SqlTypeName type) {
        switch (type) {
            case DATE:
                return value instanceof Number ? LocalDate.ofEpochDay(((Number) value).longValue()) : value;
            case TIME:
                return value instanceof Number ? LocalTime.ofNanoOfDay(((Number) value).longValue() * 1_000_000) : value;
            case TIMESTAMP:
                return value instanceof Number
                        ? LocalDateTime.ofInstant(Instant.ofEpochMilli(((Number) value).longValue()), ZoneOffset.UTC) : value;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return value instanceof Number
                        ? Instant.ofEpochMilli(((Number) value).longValue()).atOffset(ZoneOffset.UTC) : value;
            default:
                return value;
        }
    }
}
