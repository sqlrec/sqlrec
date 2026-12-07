package com.sqlrec.common.utils;

import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.sql.type.SqlTypeName;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

/** Converts connector values between Java storage types and Calcite's enumerable representation. */
public final class CalciteValueUtils {
    private CalciteValueUtils() {
    }

    public static boolean isTemporalOrBinary(SqlTypeName type) {
        switch (type) {
            case DATE:
            case TIME:
            case TIMESTAMP:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
            case BINARY:
            case VARBINARY:
                return true;
            default:
                return false;
        }
    }

    public static Object toCalcite(Object value, SqlTypeName type) {
        switch (type) {
            case DATE:
                return value instanceof LocalDate ? Math.toIntExact(((LocalDate) value).toEpochDay()) : value;
            case TIME:
                return value instanceof LocalTime ? (int) (((LocalTime) value).toNanoOfDay() / 1_000_000) : value;
            case TIMESTAMP:
                return value instanceof LocalDateTime
                        ? ((LocalDateTime) value).toInstant(ZoneOffset.UTC).toEpochMilli() : value;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return value instanceof OffsetDateTime ? ((OffsetDateTime) value).toInstant().toEpochMilli() : value;
            case BINARY:
            case VARBINARY:
                return value instanceof byte[] ? new ByteString((byte[]) value) : value;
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
            case BINARY:
            case VARBINARY:
                return value instanceof ByteString ? ((ByteString) value).getBytes() : value;
            default:
                return value;
        }
    }
}
