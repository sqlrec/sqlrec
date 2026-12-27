package com.sqlrec.common.utils;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.config.CalciteConnectionConfigImpl;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlTypeNameSpec;
import org.apache.calcite.sql.SqlUserDefinedTypeNameSpec;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlAbstractParserImpl;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.flink.sql.parser.impl.FlinkSqlParserImpl;
import org.apache.flink.sql.parser.impl.FlinkSqlParserImplConstants;
import org.apache.flink.sql.parser.impl.ParseException;
import org.apache.flink.sql.parser.impl.TokenMgrError;
import org.apache.flink.sql.parser.type.ExtendedSqlCollectionTypeNameSpec;
import org.apache.flink.sql.parser.type.SqlMapTypeNameSpec;

import java.io.StringReader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

/** Parses SQL types and builds and compares Calcite schemas. */
public class DataTypeUtils {
    private static final RelDataTypeFactory RUNTIME_TYPES = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);

    /** Normalize storage schemas without changing CAST expressions or copying already normalized fields. */
    public static List<RelDataTypeField> runtimeFields(List<RelDataTypeField> fields) {
        // Conditions and void functions can have no output schema.
        if (fields == null) {
            return null;
        }
        List<RelDataTypeField> result = fields;
        for (int i = 0; i < fields.size(); i++) {
            RelDataTypeField field = fields.get(i);
            RelDataType type = runtimeType(RUNTIME_TYPES, field.getType());
            if (type != field.getType()) {
                if (result == fields) {
                    result = new ArrayList<>(fields);
                }
                result.set(i, new RelDataTypeFieldImpl(field.getName(), field.getIndex(), type));
            }
        }
        return result;
    }

    private static RelDataType runtimeType(RelDataTypeFactory factory, RelDataType type) {
        RelDataType result;
        switch (type.getSqlTypeName()) {
            case VARCHAR:
            case CHAR:
                if (type.getSqlTypeName() == SqlTypeName.VARCHAR
                        && type.getPrecision() == RelDataType.PRECISION_NOT_SPECIFIED
                        && type.getCharset() != null && type.getCollation() != null) {
                    return type;
                }
                // Includes Flink's serialized STRING (VARCHAR(2147483647)) and legacy CHAR fields.
                result = factory.createSqlType(SqlTypeName.VARCHAR);
                if (type.getCharset() != null && type.getCollation() != null) {
                    result = factory.createTypeWithCharsetAndCollation(result, type.getCharset(), type.getCollation());
                }
                break;
            case ARRAY:
            case MULTISET:
                RelDataType element = runtimeType(factory, type.getComponentType());
                if (element == type.getComponentType()) {
                    return type;
                }
                result = type.getSqlTypeName() == SqlTypeName.ARRAY
                        ? factory.createArrayType(element, -1) : factory.createMultisetType(element, -1);
                break;
            case MAP:
                RelDataType key = runtimeType(factory, type.getKeyType());
                RelDataType value = runtimeType(factory, type.getValueType());
                if (key == type.getKeyType() && value == type.getValueType()) {
                    return type;
                }
                result = factory.createMapType(key, value);
                break;
            default:
                return type;
        }
        return factory.createTypeWithNullability(result, type.isNullable());
    }

    /** Builds a Calcite row type in the declared column order using SQLRec's SQL type rules. */
    public static RelDataType getRelDataType(RelDataTypeFactory typeFactory, List<FieldSchema> fieldSchemas) {
        RelDataTypeFactory.FieldInfoBuilder builder = typeFactory.builder();
        for (FieldSchema fieldSchema : fieldSchemas) {
            builder.add(fieldSchema.getName(), getRelDataType(typeFactory, fieldSchema.getType()));
        }
        return builder.build();
    }

    public static RelDataType getRelDataType(String type) {
        RelDataTypeFactory typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        return getRelDataType(typeFactory, type);
    }

    public static RelDataType getRelDataType(RelDataTypeFactory typeFactory, String type) {
        // Calcite exposes internal scalar names that are not SQL declaration syntax.
        String name = type.trim().toUpperCase(Locale.ROOT);
        String notNull = " NOT NULL";
        boolean nullable = !name.endsWith(notNull);
        if (!nullable) {
            name = name.substring(0, name.length() - notNull.length()).trim();
        }
        if (name.equals("NULL") || name.equals("UNKNOWN")) {
            return typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.get(name)), nullable);
        }

        FlinkSqlParserImpl parser = new FlinkSqlParserImpl(new StringReader(type));
        parser.switchTo(SqlAbstractParserImpl.LexicalState.BTID);
        parser.setQuotedCasing(Casing.UNCHANGED);
        parser.setUnquotedCasing(Casing.UNCHANGED);
        parser.setIdentifierMaxLength(Integer.MAX_VALUE);
        try {
            SqlDataTypeSpec spec = normalizeType(parser.ExtendedDataType());
            if (parser.getNextToken().kind != FlinkSqlParserImplConstants.EOF) {
                throw new IllegalArgumentException("Unexpected content after type: " + type);
            }
            CalciteCatalogReader catalog = new CalciteCatalogReader(CalciteSchema.createRootSchema(false),
                    List.of(), typeFactory, new CalciteConnectionConfigImpl(new Properties()));
            SqlValidator validator = SqlValidatorUtil.newValidator(
                    SqlStdOperatorTable.instance(), catalog, typeFactory, SqlValidator.Config.DEFAULT);
            return runtimeType(typeFactory, requireSupportedColumnType(spec.deriveType(validator, true)));
        } catch (ParseException | TokenMgrError invalidType) {
            throw new IllegalArgumentException("Invalid SQL type: " + type, invalidType);
        }
    }

    private static SqlDataTypeSpec normalizeType(SqlDataTypeSpec type) {
        return new SqlDataTypeSpec(normalizeType(type.getTypeNameSpec()), type.getParserPosition())
                .withNullable(type.getNullable());
    }

    /** Applies SQLRec's aliases to the parsed type. */
    private static SqlTypeNameSpec normalizeType(SqlTypeNameSpec type) {
        if (type instanceof SqlUserDefinedTypeNameSpec) {
            String name = type.getTypeName().getSimple().toUpperCase(Locale.ROOT);
            SqlTypeName scalar = name.equals("TEXT") ? SqlTypeName.VARCHAR : SqlTypeName.get(name);
            if (scalar == null) {
                throw new IllegalArgumentException("Unknown SQL type: " + name);
            }
            if (scalar == SqlTypeName.MAP) {
                throw new IllegalArgumentException("MAP requires key and value types");
            }
            return new SqlBasicTypeNameSpec(scalar, type.getParserPos());
        }
        if (type instanceof SqlMapTypeNameSpec) {
            SqlMapTypeNameSpec map = (SqlMapTypeNameSpec) type;
            return new SqlMapTypeNameSpec(normalizeType(map.getKeyType()), normalizeType(map.getValType()),
                    type.getParserPos());
        }
        if (type instanceof ExtendedSqlCollectionTypeNameSpec) {
            ExtendedSqlCollectionTypeNameSpec collection = (ExtendedSqlCollectionTypeNameSpec) type;
            return new ExtendedSqlCollectionTypeNameSpec(normalizeType(collection.getElementTypeName()),
                    collection.elementNullable(), collection.getCollectionTypeName(),
                    collection.unparseAsStandard(), type.getParserPos());
        }
        return type;
    }

    public static RelDataTypeField getRelDataTypeField(String name, int index, SqlTypeName typeName) {
        if (typeName == SqlTypeName.ARRAY || typeName == SqlTypeName.MULTISET || typeName == SqlTypeName.MAP) {
            throw new IllegalArgumentException("Specify a complete SQL type for " + typeName);
        }
        RelDataType type = RUNTIME_TYPES.createSqlType(typeName);
        return new RelDataTypeFieldImpl(name, index, runtimeType(RUNTIME_TYPES, requireSupportedColumnType(type)));
    }

    public static RelDataTypeField getRelDataTypeField(String name, int index, String typeName) {
        RelDataType fieldType = getRelDataType(typeName);
        return new RelDataTypeFieldImpl(name, index, fieldType);
    }

    public static List<RelDataTypeField> addTypeFields(List<RelDataTypeField> origin, List<FieldSchema> fieldsToAdd) {
        List<RelDataTypeField> newFields = new ArrayList<>(origin);
        RelDataTypeFactory typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        for (FieldSchema fieldSchema : fieldsToAdd) {
            RelDataType fieldType = getRelDataType(typeFactory, fieldSchema.getType());
            newFields.add(
                    new RelDataTypeFieldImpl(
                            fieldSchema.getName(),
                            newFields.size(),
                            fieldType
                    )
            );
        }
        return newFields;
    }

    public static List<RelDataTypeField> getRelDataTypeFields(
            List<SqlIdentifier> columnList,
            List<SqlTypeNameSpec> columnTypeList,
            SqlValidator validator
    ) {
        if (columnList.size() != columnTypeList.size()) {
            throw new RuntimeException("column list size not equal to column type list size");
        }

        List<RelDataTypeField> relDataTypeFields = new ArrayList<>();
        for (int i = 0; i < columnList.size(); i++) {
            SqlTypeNameSpec columnType = normalizeType(columnTypeList.get(i));
            SqlDataTypeSpec typeSpec = new SqlDataTypeSpec(columnType, columnType.getParserPos());
            relDataTypeFields.add(
                    new RelDataTypeFieldImpl(
                            columnList.get(i).getSimple(),
                            i,
                            runtimeType(validator.getTypeFactory(), typeSpec.deriveType(validator, true))
                    )
            );
        }
        return relDataTypeFields;
    }

    public static RelDataType requireSupportedColumnType(RelDataType type) {
        switch (type.getSqlTypeName()) {
            case ROW:
                throw new IllegalArgumentException("ROW column types are not supported");
            case BINARY:
            case VARBINARY:
                throw new IllegalArgumentException("BINARY and VARBINARY column types are not supported");
            case ARRAY:
            case MULTISET:
                requireSupportedColumnType(type.getComponentType());
                break;
            case MAP:
                requireSupportedColumnType(type.getKeyType());
                requireSupportedColumnType(type.getValueType());
                break;
            default:
                break;
        }
        return type;
    }

    public static List<RelDataTypeField> getStringTypeField(String fieldName) {
        return getStringTypeFieldList(Collections.singletonList(fieldName));
    }

    public static List<RelDataTypeField> getStringTypeFieldList(List<String> fieldName) {
        List<RelDataTypeField> fields = new ArrayList<>();
        int index = 0;
        for (String name : fieldName) {
            fields.add(getRelDataTypeField(name, index++, SqlTypeName.VARCHAR));
        }
        return fields;
    }

    public static void checkTableSchemaCompatible(
            List<RelDataTypeField> desiredFields, List<RelDataTypeField> givenFields) {
        getTableFieldMapping(desiredFields, givenFields);
    }

    /** Validates the input and copies rows only when columns need to be reordered or removed. */
    public static CacheTable adaptInputTable(CacheTable input, List<RelDataTypeField> fields) {
        int[] mapping = getTableFieldMapping(fields, input.getDataFields());
        if (mapping == null) {
            return input;
        }

        List<Object[]> rows = new ArrayList<>();
        for (Object[] row : input.scan(null)) {
            rows.add(projectRow(row, mapping));
        }
        return CacheTable.fromRows(input.getTableName(), rows, fields);
    }

    public static Object[] projectRow(Object[] row, int[] mapping) {
        Object[] result = new Object[mapping.length];
        for (int i = 0; i < mapping.length; i++) {
            result[i] = row[mapping[i]];
        }
        return result;
    }

    /** Keep downstream NULL checks even when the LIKE template contains non-null literals. */
    public static List<RelDataTypeField> nullableLikeFields(List<RelDataTypeField> fields) {
        // Calcite interns nullable types globally. Fill in missing string metadata first.
        fields = runtimeFields(fields);
        List<RelDataTypeField> result = fields;
        for (int i = 0; i < fields.size(); i++) {
            RelDataTypeField field = fields.get(i);
            if (!field.getType().isNullable()) {
                if (result == fields) {
                    result = new ArrayList<>(fields);
                }
                RelDataType type = RUNTIME_TYPES.createTypeWithNullability(field.getType(), true);
                result.set(i, new RelDataTypeFieldImpl(field.getName(), field.getIndex(), type));
            }
        }
        return List.copyOf(result);
    }

    /** Match SQL function inputs and LIKE outputs by name. A null mapping means rows can be reused. */
    public static int[] getTableFieldMapping(
            List<RelDataTypeField> desiredFields, List<RelDataTypeField> givenFields) {
        if (givenFields == null) {
            throw new IllegalArgumentException("Expected a table with a result schema");
        }
        Map<String, Integer> indexes = new HashMap<>();
        for (int i = 0; i < givenFields.size(); i++) {
            String name = givenFields.get(i).getName();
            if (indexes.put(name.toLowerCase(Locale.ROOT), i) != null) {
                throw new IllegalArgumentException("Duplicate field: " + name);
            }
        }

        int[] mapping = new int[desiredFields.size()];
        boolean needsProjection = desiredFields.size() != givenFields.size();
        for (int i = 0; i < desiredFields.size(); i++) {
            RelDataTypeField expected = desiredFields.get(i);
            String name = expected.getName().toLowerCase(Locale.ROOT);
            // Consume each source column once so duplicate declarations cannot reuse it.
            Integer index = indexes.remove(name);
            if (index == null) {
                throw new IllegalArgumentException("Missing or repeated field: " + expected.getName());
            }
            RelDataType actualType = givenFields.get(index).getType();
            if (!SqlTypeUtil.equalSansNullability(RUNTIME_TYPES, expected.getType(), actualType)) {
                throw new IllegalArgumentException("Field " + expected.getName() + " expects "
                        + expected.getType().getFullTypeString() + ", got " + actualType.getFullTypeString());
            }
            mapping[i] = index;
            if (index != i) {
                needsProjection = true;
            }
        }
        return needsProjection ? mapping : null;
    }

    /**
     * Checks that two field lists describe the same schema: same field count,
     * same field names and type names, including nested element and key/value types.
     * Nullability and type bounds are ignored; string types (CHAR/VARCHAR/...) are interchangeable.
     */
    public static void checkTableSchemaSame(
            List<RelDataTypeField> first,
            List<RelDataTypeField> second
    ) {
        if (first.size() != second.size()) {
            throw new RuntimeException("field count not equal: " + first.size() + " != " + second.size());
        }
        for (int i = 0; i < first.size(); i++) {
            RelDataTypeField expected = first.get(i);
            RelDataTypeField actual = second.get(i);
            if (!expected.getName().equalsIgnoreCase(actual.getName())) {
                throw new RuntimeException("field name not equal: " + expected.getName() + " != " + actual.getName());
            }
            if (!sameValueType(expected.getType(), actual.getType())) {
                throw new RuntimeException("field type not equal: " + expected.getType() + " != " + actual.getType());
            }
        }
    }

    /** Same scalar or nested value types, ignoring nullability, string widths and CHAR vs VARCHAR. */
    public static boolean sameValueType(RelDataType first, RelDataType second) {
        return compatibleTypes(first, second, false);
    }

    static boolean compatibleTypes(RelDataType first, RelDataType second, boolean allowRowConversion) {
        SqlTypeName firstType = first.getSqlTypeName();
        SqlTypeName secondType = second.getSqlTypeName();
        if (firstType != secondType) {
            if (allowRowConversion) {
                return secondType == SqlTypeName.NULL || SqlTypeName.STRING_TYPES.contains(firstType)
                        || (CalciteValueUtils.isTemporal(firstType)
                            && (SqlTypeName.STRING_TYPES.contains(secondType) || SqlTypeName.INT_TYPES.contains(secondType)))
                        || (SqlTypeName.NUMERIC_TYPES.contains(firstType) && SqlTypeName.NUMERIC_TYPES.contains(secondType));
            }
            return SqlTypeName.STRING_TYPES.contains(firstType) && SqlTypeName.STRING_TYPES.contains(secondType);
        }
        switch (firstType) {
            case ARRAY:
                return compatibleTypes(first.getComponentType(), second.getComponentType(), allowRowConversion);
            case MULTISET:
                // Row adaptation passes MULTISET values through.
                return allowRowConversion || compatibleTypes(first.getComponentType(), second.getComponentType(), false);
            case MAP:
                return compatibleTypes(first.getKeyType(), second.getKeyType(), allowRowConversion)
                        && compatibleTypes(first.getValueType(), second.getValueType(), allowRowConversion);
            default:
                return true;
        }
    }

    /** Common runtime schema for alternative results, preserving nullability and numeric bounds. */
    public static List<RelDataTypeField> mergeTableSchemas(
            List<RelDataTypeField> first, List<RelDataTypeField> second) {
        checkTableSchemaSame(first, second);
        RelDataTypeFactory factory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        List<RelDataTypeField> merged = new ArrayList<>();
        for (int i = 0; i < first.size(); i++) {
            RelDataType type = factory.leastRestrictive(List.of(first.get(i).getType(), second.get(i).getType()));
            if (type == null) {
                throw new IllegalArgumentException("cannot merge field types: " + first.get(i) + " and " + second.get(i));
            }
            merged.add(new RelDataTypeFieldImpl(first.get(i).getName(), i, runtimeType(factory, type)));
        }
        return merged;
    }

    /** Requires matching column names and types, widening column nullability as needed. */
    public static List<RelDataTypeField> mergeTableNullability(
            List<RelDataTypeField> referenceFields, List<RelDataTypeField> fields) {
        if (referenceFields.size() != fields.size()) {
            throw new IllegalArgumentException("Column count mismatch: " + referenceFields.size() + " vs " + fields.size());
        }
        RelDataTypeFactory factory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
        List<RelDataTypeField> merged = new ArrayList<>(referenceFields);
        for (int i = 0; i < referenceFields.size(); i++) {
            RelDataTypeField expected = referenceFields.get(i);
            RelDataTypeField actual = fields.get(i);
            if (!expected.getName().equalsIgnoreCase(actual.getName())) {
                throw new IllegalArgumentException("Column name mismatch at index " + i
                        + ": " + expected.getName() + " vs " + actual.getName());
            }
            RelDataType expectedType = expected.getType();
            RelDataType actualType = actual.getType();
            if (!SqlTypeUtil.equalSansNullability(factory, expectedType, actualType)) {
                throw new IllegalArgumentException("Column type mismatch at index " + i
                        + ": " + expectedType.getFullTypeString() + " vs " + actualType.getFullTypeString());
            }
            if (!expectedType.isNullable() && actualType.isNullable()) {
                merged.set(i, new RelDataTypeFieldImpl(expected.getName(), expected.getIndex(), actualType));
            }
        }
        return merged;
    }

    /** Returns the first case-insensitive match's field index, or -1 if absent. */
    public static int findFieldIndex(List<RelDataTypeField> fields, String fieldName) {
        for (RelDataTypeField field : fields) {
            if (field.getName().equalsIgnoreCase(fieldName)) {
                return field.getIndex();
            }
        }
        return -1;
    }
}
