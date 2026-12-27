package com.sqlrec.common.utils;

import com.sqlrec.common.schema.CacheTable;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.sql.type.BasicSqlType;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DataTypeUtilsTest {
    private final RelDataTypeFactory factory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);

    @Test
    void libraryParserKeepsCalciteDefaultsAndNumericRepresentations() {
        for (String name : List.of("DECIMAL", "VARCHAR", "TIMESTAMP", "REAL", "FLOAT", "ANY", "NULL", "UNKNOWN",
                "TIMESTAMP_WITH_LOCAL_TIME_ZONE")) {
            RelDataType expected = factory.createTypeWithNullability(factory.createSqlType(SqlTypeName.get(name)), true);
            assertEquals(expected, DataTypeUtils.getRelDataType(factory, name), name);
        }
        RelDataType varchar = DataTypeUtils.getRelDataType("VARCHAR");
        assertEquals(varchar, DataTypeUtils.getRelDataType("STRING"));
        assertEquals(varchar, DataTypeUtils.getRelDataType("TEXT"));
        assertEquals(factory.createTypeWithNullability(factory.createSqlType(SqlTypeName.UNKNOWN), false),
                DataTypeUtils.getRelDataType("UNKNOWN NOT NULL"));
    }

    @Test
    void preservesAliasesInsideCollections() {
        RelDataType map = DataTypeUtils.getRelDataType("MAP<TEXT, ARRAY<STRING NOT NULL>>");
        assertEquals(DataTypeUtils.getRelDataType("VARCHAR"), map.getKeyType());
        assertEquals(DataTypeUtils.getRelDataType("VARCHAR NOT NULL"), map.getValueType().getComponentType());
    }

    @Test
    void libraryParserRejectsBrokenNestingAndTrailingContent() {
        for (String invalid : List.of("MAP<INTEGER>", "ARRAY<INTEGER", "ARRAY<INTEGER>>", "INTEGER trailing")) {
            assertThrows(IllegalArgumentException.class, () -> DataTypeUtils.getRelDataType(invalid), invalid);
        }
    }

    @Test
    void mapRequiresKeyAndValueTypes() {
        for (String type : List.of("MAP", "ARRAY<MAP>")) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                    () -> DataTypeUtils.getRelDataType(type));
            assertEquals("MAP requires key and value types", error.getMessage());
        }
    }

    @Test
    void rejectsCollectionTypesWithoutTypeArguments() {
        for (SqlTypeName type : List.of(SqlTypeName.ARRAY, SqlTypeName.MULTISET, SqlTypeName.MAP)) {
            var error = assertThrows(IllegalArgumentException.class,
                    () -> DataTypeUtils.getRelDataTypeField("items", 0, type));
            assertEquals("Specify a complete SQL type for " + type, error.getMessage());
        }
    }

    @Test
    void normalizesNestedStringsWhilePreservingDecimalBounds() {
        RelDataType type = DataTypeUtils.getRelDataType(
                "MAP<VARCHAR(12) NOT NULL, ARRAY<DECIMAL(8, 2)>> NOT NULL");
        assertEquals(SqlTypeName.MAP, type.getSqlTypeName());
        assertFalse(type.isNullable());
        assertFalse(type.getKeyType().isNullable());
        assertEquals(SqlTypeName.VARCHAR, type.getKeyType().getSqlTypeName());
        assertEquals(RelDataType.PRECISION_NOT_SPECIFIED, type.getKeyType().getPrecision());
        RelDataType amount = type.getValueType().getComponentType();
        assertEquals(8, amount.getPrecision());
        assertEquals(2, amount.getScale());
    }

    @Test
    void rejectsRowColumnTypesAtAnyDepth() {
        for (String type : List.of("ROW<id INT>", "ARRAY<ROW<id INT>>", "MAP<ROW<id INT>, INT>",
                "MAP<STRING, ARRAY<ROW<id INT>>>")) {
            var error = assertThrows(IllegalArgumentException.class, () -> DataTypeUtils.getRelDataType(type));
            assertEquals("ROW column types are not supported", error.getMessage());
        }
    }

    @Test
    void preservesNullabilityForScalarAndNestedTypes() {
        for (String type : List.of("INTEGER", "VARCHAR(20)", "DECIMAL(12,2)", "TIMESTAMP(3)",
                "ARRAY<INTEGER>")) {
            assertTrue(DataTypeUtils.getRelDataType(type).isNullable(), type);
            assertFalse(DataTypeUtils.getRelDataType(type + " NOT NULL").isNullable(), type);
        }
        RelDataType array = DataTypeUtils.getRelDataType("ARRAY<ARRAY<INTEGER NOT NULL> NOT NULL>");
        assertTrue(array.isNullable());
        assertFalse(array.getComponentType().isNullable());
        assertFalse(array.getComponentType().getComponentType().isNullable());
    }

    @Test
    public void testGetRelDataTypeDecimalWithPrecisionAndScale() {
        RelDataType type = DataTypeUtils.getRelDataType("decimal(18, 6)");

        assertEquals(SqlTypeName.DECIMAL, type.getSqlTypeName());
        assertEquals(18, type.getPrecision());
        assertEquals(6, type.getScale());
    }

    @Test
    public void testGetRelDataTypeDecimalWithDefaultScale() {
        RelDataType type = DataTypeUtils.getRelDataType("DECIMAL(12)");

        assertEquals(SqlTypeName.DECIMAL, type.getSqlTypeName());
        assertEquals(12, type.getPrecision());
        assertEquals(0, type.getScale());
    }

    @Test
    void stringDeclarationsHaveOneRuntimeType() {
        var varchar = factory.createSqlType(SqlTypeName.VARCHAR);
        for (String declaration : List.of("STRING", "TEXT", "CHAR(20)", "VARCHAR", "varchar ( 100 )",
                "VARCHAR(2147483647)")) {
            assertEquals(factory.createTypeWithNullability(varchar, true), DataTypeUtils.getRelDataType(declaration));
            assertEquals(varchar, DataTypeUtils.getRelDataType(declaration + " NOT NULL"));
        }
    }

    @Test
    void varcharFieldsHaveCharsetAndCollationBeforeAndAfterLike() {
        var raw = fields(new BasicSqlType(RelDataTypeSystem.DEFAULT, SqlTypeName.VARCHAR));
        var normalized = DataTypeUtils.runtimeFields(raw);
        var nullable = DataTypeUtils.nullableLikeFields(raw);
        assertFalse(normalized.get(0).getType().isNullable());
        assertTrue(nullable.get(0).getType().isNullable());
        assertSame(normalized, DataTypeUtils.runtimeFields(normalized));
        for (var schema : List.of(DataTypeUtils.getStringTypeField("value"), normalized, nullable)) {
            var type = schema.get(0).getType();
            assertNotNull(type.getCharset());
            assertNotNull(type.getCollation());
            assertEquals(RelDataType.PRECISION_NOT_SPECIFIED, type.getPrecision());
        }
    }

    @Test
    void runtimeFieldsPreservesAbsentAndEmptySchemas() {
        assertNull(DataTypeUtils.runtimeFields(null));
        List<RelDataTypeField> empty = List.of();
        assertSame(empty, DataTypeUtils.runtimeFields(empty));
    }

    @Test
    void cacheNormalizesNestedFieldsWithoutChangingValuesOrSourceSchema() {
        var element = factory.createSqlType(SqlTypeName.CHAR, 3);
        var original = fields(factory.createArrayType(element, -1));
        Object[] row = {List.of("a  ")};
        var table = CacheTable.fromRows("labels", List.<Object[]>of(row), original);
        assertEquals(factory.createSqlType(SqlTypeName.VARCHAR),
                table.getDataFields().get(0).getType().getComponentType());
        assertEquals(element, original.get(0).getType().getComponentType());
        assertSame(row, table.scan(null).first());
    }

    @Test
    void parsesParameterizedTemporalTypes() {
        assertType("TIME(0)", SqlTypeName.TIME, 0);
        assertType(" time ( 3 ) not null ", SqlTypeName.TIME, 3);
        assertType("TIMESTAMP(3)", SqlTypeName.TIMESTAMP, 3);
        // Calcite 1.32 represents timestamps with at most millisecond precision.
        assertType("TIMESTAMP(6) NOT NULL", SqlTypeName.TIMESTAMP, 3);
        assertType("timestamp ( 3 ) with local time zone not null",
                SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3);
    }

    @Test
    void rejectsBinaryColumnsAndNestedBinaryTypes() {
        for (String type : List.of("BINARY(1)", "VARBINARY(16) NOT NULL", "BYTES",
                "ARRAY<VARBINARY(16)>", "MAP<STRING, ARRAY<BYTES>>")) {
            var error = assertThrows(IllegalArgumentException.class, () -> DataTypeUtils.getRelDataType(type), type);
            assertEquals("BINARY and VARBINARY column types are not supported", error.getMessage());
        }
    }

    @Test
    void parsesParameterizedTypesInsideArraysAndRejectsMalformedTypes() {
        RelDataType element = DataTypeUtils.getRelDataType("ARRAY<TIMESTAMP(6) NOT NULL>").getComponentType();
        assertNotNull(element);
        assertEquals(SqlTypeName.TIMESTAMP, element.getSqlTypeName());
        for (String invalid : List.of("BINARY(foo)", "TIME(-1)", "TIMESTAMP(3, 2)",
                "BOOLEAN(1)", "BINARY(1) WITH LOCAL TIME ZONE")) {
            assertThrows(RuntimeException.class, () -> DataTypeUtils.getRelDataType(invalid), invalid);
        }
    }

    @Test
    public void testGetRelDataTypeNestedParameterizedArray() {
        RelDataType type = DataTypeUtils.getRelDataType("ARRAY<ARRAY<DECIMAL(10, 2)>>");

        assertEquals(SqlTypeName.ARRAY, type.getSqlTypeName());
        RelDataType nestedArrayType = type.getComponentType();
        assertNotNull(nestedArrayType);
        assertEquals(SqlTypeName.ARRAY, nestedArrayType.getSqlTypeName());
        RelDataType decimalType = nestedArrayType.getComponentType();
        assertNotNull(decimalType);
        assertEquals(SqlTypeName.DECIMAL, decimalType.getSqlTypeName());
        assertEquals(10, decimalType.getPrecision());
        assertEquals(2, decimalType.getScale());
    }

    @Test
    public void testGetRelDataTypeAliasesAndInvalidType() {
        assertEquals(SqlTypeName.INTEGER, DataTypeUtils.getRelDataType(" int ").getSqlTypeName());
        assertEquals(SqlTypeName.VARCHAR, DataTypeUtils.getRelDataType("string not null").getSqlTypeName());
        assertThrows(RuntimeException.class, () -> DataTypeUtils.getRelDataType("DECIMAL(foo, 2)"));
    }

    @Test
    void reusesInputTableWhenColumnsAlreadyMatch() {
        var expected = DataTypeUtils.getStringTypeFieldList(List.of("id", "category"));
        var input = CacheTable.placeholder("items", DataTypeUtils.getStringTypeFieldList(List.of("ID", "category")));
        assertSame(input, DataTypeUtils.adaptInputTable(input, expected));
    }

    @Test
    void reordersColumnsWithoutDroppingAny() {
        var expected = DataTypeUtils.getStringTypeFieldList(List.of("id", "category"));
        var input = CacheTable.fromRows("items", List.<Object[]>of(new Object[]{"books", "7"}),
                DataTypeUtils.getStringTypeFieldList(List.of("category", "id")));

        var result = DataTypeUtils.adaptInputTable(input, expected);
        assertEquals(expected, result.getDataFields());
        assertArrayEquals(new Object[]{"7", "books"}, result.scan(null).single());
    }

    @Test
    void matchesTypesByNameWhenColumnsAreReordered() {
        var expected = factory.builder().add("id", SqlTypeName.BIGINT).add("name", SqlTypeName.VARCHAR)
                .add("score", SqlTypeName.DOUBLE).build().getFieldList();
        var actual = factory.builder().add("score", SqlTypeName.DOUBLE).add("id", SqlTypeName.BIGINT)
                .add("name", SqlTypeName.VARCHAR).build().getFieldList();
        var input = CacheTable.fromRows("items", List.<Object[]>of(new Object[]{0.85, 7L, "book"}), actual);

        var result = DataTypeUtils.adaptInputTable(input, expected);
        assertEquals(expected, result.getDataFields());
        assertArrayEquals(new Object[]{7L, "book", 0.85}, result.scan(null).single());
    }

    @Test
    void projectsEmptyInputToDeclaredSchema() {
        var expected = DataTypeUtils.getStringTypeFieldList(List.of("id", "category"));
        var input = CacheTable.fromRows("items", List.of(),
                DataTypeUtils.getStringTypeFieldList(List.of("category", "extra", "id")));

        var result = DataTypeUtils.adaptInputTable(input, expected);
        assertEquals(expected, result.getDataFields());
        assertEquals(0, result.scan(null).count());
    }

    @Test
    void preservesNullValuesDuringProjection() {
        var expected = DataTypeUtils.getStringTypeFieldList(List.of("id", "category"));
        var input = CacheTable.fromRows("items", List.<Object[]>of(new Object[]{null, "extra", "7"}),
                DataTypeUtils.getStringTypeFieldList(List.of("category", "extra", "id")));

        var result = DataTypeUtils.adaptInputTable(input, expected);
        assertArrayEquals(new Object[]{"7", null}, result.scan(null).single());
    }

    @Test
    void projectsInputTableInDeclarationOrder() {
        var expected = DataTypeUtils.getStringTypeFieldList(List.of("id", "category"));
        var input = CacheTable.fromRows("items", List.<Object[]>of(new Object[]{"books", "extra", "7"}),
                DataTypeUtils.getStringTypeFieldList(List.of("category", "extra", "ID")));

        var result = DataTypeUtils.adaptInputTable(input, expected);
        assertNotSame(input, result);
        assertEquals("items", result.getTableName());
        assertEquals(expected, result.getDataFields());
        assertArrayEquals(new Object[]{"7", "books"}, result.scan(null).single());
    }

    @Test
    void rejectsMissingDuplicateOrIncompatibleInputFields() {
        var expected = DataTypeUtils.getStringTypeField("id");
        for (var fields : List.of(DataTypeUtils.getStringTypeField("other"),
                DataTypeUtils.getStringTypeFieldList(List.of("id", "ID")),
                List.of(DataTypeUtils.getRelDataTypeField("id", 0, SqlTypeName.INTEGER)))) {
            var input = CacheTable.placeholder("items", fields);
            assertThrows(IllegalArgumentException.class, () -> DataTypeUtils.adaptInputTable(input, expected));
        }
    }

    @Test
    void rejectsDifferentArrayAndMultisetElementTypesAtAnyDepth() {
        RelDataType integer = factory.createSqlType(SqlTypeName.INTEGER);
        RelDataType bigint = factory.createSqlType(SqlTypeName.BIGINT);
        assertIncompatible(integer, bigint);
        assertIncompatible(factory.createArrayType(integer, -1), factory.createArrayType(bigint, -1));
        assertIncompatible(factory.createArrayType(integer, -1),
                factory.createArrayType(factory.createSqlType(SqlTypeName.ANY), -1));
        assertIncompatible(factory.createMultisetType(integer, -1), factory.createMultisetType(bigint, -1));
        assertIncompatible(DataTypeUtils.getRelDataType("ARRAY<ARRAY<INTEGER>>"),
                DataTypeUtils.getRelDataType("ARRAY<ARRAY<BIGINT>>"));
    }

    @Test
    void rejectsDifferentMapKeyAndValueTypes() {
        RelDataType integer = factory.createSqlType(SqlTypeName.INTEGER);
        RelDataType bigint = factory.createSqlType(SqlTypeName.BIGINT);
        assertIncompatible(factory.createMapType(integer, integer), factory.createMapType(bigint, integer));
        assertIncompatible(factory.createMapType(integer, integer), factory.createMapType(integer, bigint));
        assertIncompatible(factory.createMapType(integer, factory.createArrayType(integer, -1)),
                factory.createMapType(integer, factory.createArrayType(bigint, -1)));
    }

    @Test
    void fieldMappingIgnoresCaseAndRejectsDuplicateNamesOnEitherSide() {
        var id = DataTypeUtils.getRelDataTypeField("id", 0, "INTEGER");
        var upper = DataTypeUtils.getRelDataTypeField("ID", 0, "INTEGER");
        var duplicate = DataTypeUtils.getRelDataTypeField("ID", 1, "INTEGER");
        assertNull(DataTypeUtils.getTableFieldMapping(List.of(id), List.of(upper)));
        assertThrows(IllegalArgumentException.class,
                () -> DataTypeUtils.getTableFieldMapping(List.of(id), List.of(id, duplicate)));
        assertThrows(IllegalArgumentException.class,
                () -> DataTypeUtils.checkTableSchemaCompatible(List.of(id, duplicate), List.of(id)));
    }

    @Test
    void likeOnlyWidensTopLevelNullability() {
        var element = factory.createSqlType(SqlTypeName.INTEGER);
        var array = factory.createArrayType(element, -1);
        var declared = DataTypeUtils.nullableLikeFields(fields(array));
        assertTrue(declared.get(0).getType().isNullable());
        assertFalse(declared.get(0).getType().getComponentType().isNullable());
        assertNull(DataTypeUtils.getTableFieldMapping(declared, fields(array)));
        assertNull(DataTypeUtils.getTableFieldMapping(fields(array), declared));

        var nullableElements = factory.createArrayType(factory.createTypeWithNullability(element, true), -1);
        assertThrows(IllegalArgumentException.class,
                () -> DataTypeUtils.checkTableSchemaCompatible(declared, fields(nullableElements)));
    }

    @Test
    void fieldMappingChecksDecimalBoundsAfterReordering() {
        var expected = DataTypeUtils.getRelDataTypeField("amount", 0, "DECIMAL(12,4)");
        var extra = DataTypeUtils.getRelDataTypeField("extra_col", 0, "INTEGER");
        for (String type : List.of("DECIMAL(18,4)", "DECIMAL(12,2)")) {
            var actual = DataTypeUtils.getRelDataTypeField("amount", 1, type);
            var input = CacheTable.placeholder("items", List.of(extra, actual));
            assertThrows(IllegalArgumentException.class,
                    () -> DataTypeUtils.adaptInputTable(input, List.of(expected)));
        }
    }

    @Test
    void fieldMappingChecksTemporalPrecisionAndNestedDecimalScale() {
        for (String format : List.of("TIMESTAMP(%d)", "MAP<VARCHAR, ARRAY<DECIMAL(12,%d)>>")) {
            var expected = fields(DataTypeUtils.getRelDataType(String.format(format, 3)));
            var actual = fields(DataTypeUtils.getRelDataType(String.format(format, 0)));
            assertThrows(IllegalArgumentException.class, () -> DataTypeUtils.getTableFieldMapping(expected, actual));
        }
    }

    @Test
    void acceptsIdenticalNestedTypes() {
        RelDataType type = factory.createArrayType(factory.createMapType(
                factory.createSqlType(SqlTypeName.INTEGER),
                factory.createSqlType(SqlTypeName.BIGINT)), -1);
        DataTypeUtils.checkTableSchemaSame(fields(type), fields(type));
        DataTypeUtils.checkTableSchemaCompatible(fields(type), fields(type));
        assertEquals(type, DataTypeUtils.mergeTableSchemas(fields(type), fields(type)).get(0).getType());
    }

    @Test
    void preservesNestedNullabilityAndNormalizesMergedStrings() {
        RelDataType first = factory.createArrayType(factory.createSqlType(SqlTypeName.CHAR, 1), -1);
        RelDataType second = factory.createTypeWithNullability(factory.createArrayType(
                factory.createTypeWithNullability(factory.createSqlType(SqlTypeName.VARCHAR, 20), true), -1), true);

        assertThrows(IllegalArgumentException.class,
                () -> DataTypeUtils.checkTableSchemaCompatible(fields(first), fields(second)));
        RelDataType merged = DataTypeUtils.mergeTableSchemas(fields(first), fields(second)).get(0).getType();
        assertTrue(merged.isNullable());
        assertTrue(merged.getComponentType().isNullable());
        assertEquals(SqlTypeName.VARCHAR, merged.getComponentType().getSqlTypeName());
        assertEquals(RelDataType.PRECISION_NOT_SPECIFIED, merged.getComponentType().getPrecision());
    }

    private void assertIncompatible(RelDataType first, RelDataType second) {
        for (List<RelDataType> pair : List.of(List.of(first, second), List.of(second, first))) {
            List<RelDataTypeField> left = fields(pair.get(0));
            List<RelDataTypeField> right = fields(pair.get(1));
            RuntimeException error = assertThrows(RuntimeException.class,
                    () -> DataTypeUtils.checkTableSchemaSame(left, right));
            assertTrue(error.getMessage().contains(first.toString()), error.getMessage());
            assertTrue(error.getMessage().contains(second.toString()), error.getMessage());
            assertThrows(RuntimeException.class, () -> DataTypeUtils.checkTableSchemaCompatible(left, right));
            assertThrows(RuntimeException.class, () -> DataTypeUtils.mergeTableSchemas(left, right));
        }
    }

    private List<RelDataTypeField> fields(RelDataType type) {
        return List.of(new RelDataTypeFieldImpl("value", 0, type));
    }

    private void assertType(String sql, SqlTypeName expectedType, int precision) {
        RelDataType type = DataTypeUtils.getRelDataType(sql);
        assertEquals(expectedType, type.getSqlTypeName(), sql);
        assertEquals(precision, type.getPrecision(), sql);
    }
}
