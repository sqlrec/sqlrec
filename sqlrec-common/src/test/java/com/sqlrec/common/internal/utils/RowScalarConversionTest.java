package com.sqlrec.common.internal.utils;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.*;

class RowScalarConversionTest {
    @Test
    void stringAndSqlTypeTargetsUseTheSameNumericConversions() {
        String[] types = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "FLOAT", "REAL", "DOUBLE", "DECIMAL"};
        Class<?>[] classes = {Byte.class, Short.class, Integer.class, Long.class,
                Double.class, Float.class, Double.class, BigDecimal.class};
        for (int i = 0; i < types.length; i++) {
            Object parsed = RowTransformUtils.convertScalar("42", types[i]);
            assertEquals(classes[i], parsed.getClass(), types[i]);
            assertEquals(parsed, RowTransformUtils.convertScalar("42", SqlTypeName.get(types[i])));
            assertEquals(parsed, RowTransformUtils.convertScalar(42, SqlTypeName.get(types[i])));
        }
        assertEquals(new BigDecimal("30.5"), RowTransformUtils.convertScalar(30.5d, SqlTypeName.DECIMAL));
        assertEquals(new BigDecimal("42.75"), RowTransformUtils.convertScalar("42.75", SqlTypeName.DECIMAL));
        assertEquals(30L, RowTransformUtils.convertScalar(30.7, SqlTypeName.BIGINT));
    }

    @Test
    void floatingPointValuesMatchCalciteJavaTypes() {
        JavaTypeFactoryImpl factory = new JavaTypeFactoryImpl();
        for (SqlTypeName type : new SqlTypeName[]{SqlTypeName.FLOAT, SqlTypeName.REAL, SqlTypeName.DOUBLE}) {
            Class<?> expectedClass = (Class<?>) factory.getJavaClass(
                    factory.createTypeWithNullability(factory.createSqlType(type), true));
            for (Object source : new Object[]{0.25f, 0.25d, "0.25", 1}) {
                Object converted = RowTransformUtils.convertScalar(source, type);
                assertEquals(expectedClass, converted.getClass(), type + " from " + source.getClass());
                double expected = source instanceof Number
                        ? ((Number) source).doubleValue() : Double.parseDouble((String) source);
                assertEquals(expected, ((Number) converted).doubleValue());
            }
            assertNull(RowTransformUtils.convertScalar(null, type));
        }
    }

    @Test
    void preservesAliasesBooleanNullAndPassThroughTypes() {
        assertEquals(42, RowTransformUtils.convertScalar("42", "int"));
        assertEquals(new BigDecimal("1.25"), RowTransformUtils.convertScalar("1.25", "numeric"));
        assertEquals("42", RowTransformUtils.convertScalar(42, "TEXT"));
        assertEquals("true", RowTransformUtils.convertScalar(true, "STRING"));
        assertEquals(true, RowTransformUtils.convertScalar("TRUE", "BOOLEAN"));
        assertEquals(false, RowTransformUtils.convertScalar("not-a-boolean", "BOOLEAN"));
        assertNull(RowTransformUtils.convertScalar(null, "INTEGER"));
        Object value = new Object();
        assertSame(value, RowTransformUtils.convertScalar(value, "unknown"));
        assertSame(value, RowTransformUtils.convertScalar(value, "ARRAY<INTEGER>"));
    }

    @Test
    void temporalValuesUseCalciteDaysAndMilliseconds() {
        assertEquals(-1, RowTransformUtils.convertScalar("1969-12-31", SqlTypeName.DATE));
        assertEquals(-1, RowTransformUtils.convertScalar(-1L, SqlTypeName.DATE));
        assertEquals(45_296_123, RowTransformUtils.convertScalar("12:34:56.123", SqlTypeName.TIME));
        assertEquals(-877L, RowTransformUtils.convertScalar("1969-12-31 23:59:59.123", SqlTypeName.TIMESTAMP));
        assertEquals(-877L, RowTransformUtils.convertScalar("-877", SqlTypeName.TIMESTAMP));
        assertEquals(-877L, RowTransformUtils.convertScalar("1970-01-01T07:59:59.123+08:00",
                SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE));
        assertEquals(-877L, RowTransformUtils.convertScalar("1969-12-31 23:59:59.123 UTC",
                SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE));
    }

    @Test
    void rejectsMalformedNumbersAndUnsupportedNumericSources() {
        assertThrows(IllegalArgumentException.class, () -> RowTransformUtils.convertScalar("128", "TINYINT"));
        assertThrows(IllegalArgumentException.class, () -> RowTransformUtils.convertScalar("1.5", "INTEGER"));
        assertThrows(IllegalArgumentException.class, () -> RowTransformUtils.convertScalar("bad", "DOUBLE"));
        assertThrows(IllegalArgumentException.class,
                () -> RowTransformUtils.convertScalar(new Object(), SqlTypeName.INTEGER));
    }

    @Test
    void typeNamesAreIndependentOfTheDefaultLocale() {
        Locale previous = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertEquals(42, RowTransformUtils.convertScalar("42", "integer"));
            assertEquals(SqlTypeName.INTEGER, DataTypeUtils.getRelDataType("integer").getSqlTypeName());
        } finally {
            Locale.setDefault(previous);
        }
    }
}
