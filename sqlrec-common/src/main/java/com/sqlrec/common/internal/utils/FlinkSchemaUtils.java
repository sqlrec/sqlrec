package com.sqlrec.common.internal.utils;

import com.sqlrec.common.schema.ConnectorTableMetadata;
import com.sqlrec.common.schema.FieldSchema;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.*;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

public class FlinkSchemaUtils {
    /** Keep field types and primary key indexes aligned with Flink's physical RowData. */
    public static ResolvedSchema physicalSchema(ResolvedSchema schema) {
        return new ResolvedSchema(
                schema.getColumns().stream().filter(Column::isPhysical).collect(Collectors.toList()),
                List.of(), schema.getPrimaryKey().orElse(null));
    }

    /** Reads execution metadata without changing Flink's existing field type conversion rules. */
    public static ConnectorTableMetadata getConnectorTableMetadata(
            String database, String tableName, Map<String, String> options, ResolvedSchema schema) {
        return new ConnectorTableMetadata(database, tableName, options,
                getFieldSchemas(schema), List.of(getPrimaryKey(schema)));
    }

    public static List<FieldSchema> getFieldSchemas(ResolvedSchema schema) {
        List<FieldSchema> fieldSchemas = new ArrayList<>();
        for (Column col : schema.getColumns()) {
            LogicalType type = col.getDataType().getLogicalType();
            requireSupportedColumnType(type);
            String typeName;
            switch (type.getTypeRoot()) {
                case ARRAY:
                case MAP:
                case DECIMAL:
                case TIME_WITHOUT_TIME_ZONE:
                case TIMESTAMP_WITHOUT_TIME_ZONE:
                    typeName = type.asSummaryString();
                    break;
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                    typeName = "TIMESTAMP(" + ((LocalZonedTimestampType) type).getPrecision()
                            + ") WITH LOCAL TIME ZONE";
                    break;
                default:
                    typeName = type.getTypeRoot().name();
            }
            fieldSchemas.add(new FieldSchema(col.getName(), typeName));
        }
        return fieldSchemas;
    }

    public static void requireSupportedColumnType(LogicalType type) {
        if (LogicalTypeChecks.hasNested(type, nested -> nested.getTypeRoot() == LogicalTypeRoot.ROW)) {
            throw new ValidationException("ROW column types are not supported");
        }
        if (LogicalTypeChecks.hasNested(type, nested -> nested.getTypeRoot() == LogicalTypeRoot.BINARY
                || nested.getTypeRoot() == LogicalTypeRoot.VARBINARY)) {
            throw new ValidationException("BINARY and VARBINARY column types are not supported");
        }
    }

    public static String getPrimaryKey(ResolvedSchema schema) {
        Optional<UniqueConstraint> uniqueConstraint = schema.getPrimaryKey();
        if (uniqueConstraint.isPresent()) {
            List<String> primaryKeys = uniqueConstraint.get().getColumns();
            if (primaryKeys.size() != 1) {
                throw new IllegalArgumentException("table must have only one primary key");
            }
            return primaryKeys.get(0);
        }
        throw new IllegalArgumentException("table must have primary key");
    }

    public static <T> ConfigOption<T> toFlinkConfigOption(com.sqlrec.common.config.ConfigOption<T> configOption) {
        ConfigOptions.OptionBuilder optionBuilder = ConfigOptions.key(configOption.getKey());
        if (configOption.getDefaultValue() != null) {
            return optionBuilder.defaultValue(configOption.getDefaultValue());
        }

        Class<T> type = configOption.getType();
        if (type == String.class || type == Character.class) {
            return (ConfigOption<T>) optionBuilder.stringType().noDefaultValue();
        } else if (type == Integer.class || type == Short.class || type == Byte.class) {
            return (ConfigOption<T>) optionBuilder.intType().noDefaultValue();
        } else if (type == Long.class) {
            return (ConfigOption<T>) optionBuilder.longType().noDefaultValue();
        } else if (type == Double.class) {
            return (ConfigOption<T>) optionBuilder.doubleType().noDefaultValue();
        } else if (type == Float.class) {
            return (ConfigOption<T>) optionBuilder.floatType().noDefaultValue();
        } else if (type == Boolean.class) {
            return (ConfigOption<T>) optionBuilder.booleanType().noDefaultValue();
        }

        throw new UnsupportedOperationException("Not supported type: " + type);
    }

    public static Object[] transform(RowData record, List<DataType> dataTypes) {
        Object[] values = new Object[record.getArity()];
        for (int i = 0; i < record.getArity(); ++i) {
            DataType dataType = dataTypes.get(i);
            values[i] = typeConversion(dataType.getLogicalType(), record, i);
        }
        return values;
    }

    /** Converts a decoded row to Flink's internal row representation. */
    public static GenericRowData toRowData(Object[] values, List<DataType> dataTypes) {
        if (values == null || dataTypes == null || values.length != dataTypes.size()) {
            throw new IllegalArgumentException("row size must match the Flink table schema");
        }
        GenericRowData rowData = new GenericRowData(dataTypes.size());
        for (int i = 0; i < dataTypes.size(); i++) {
            rowData.setField(i, toFlinkValue(values[i], dataTypes.get(i).getLogicalType()));
        }
        return rowData;
    }

    /** Converts a decoded field value to the internal type required by a Flink logical type. */
    public static Object toFlinkValue(Object value, LogicalType type) {
        if (value == null) {
            return null;
        }
        switch (type.getTypeRoot()) {
            case TINYINT:
                return ((Number) value).byteValue();
            case SMALLINT:
                return ((Number) value).shortValue();
            case INTEGER:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
                return ((Number) value).intValue();
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return TimestampData.fromEpochMillis(((Number) value).longValue());
            case BIGINT:
                return ((Number) value).longValue();
            // Flink FLOAT uses Float, unlike Calcite's SQL FLOAT representation.
            case FLOAT:
                return ((Number) value).floatValue();
            case DOUBLE:
                return ((Number) value).doubleValue();
            case CHAR:
            case VARCHAR:
                return StringData.fromString(value.toString());
            case DECIMAL:
                DecimalType decimalType = (DecimalType) type;
                BigDecimal decimal = value instanceof BigDecimal
                        ? (BigDecimal) value : new BigDecimal(value.toString());
                return DecimalData.fromBigDecimal(
                        decimal, decimalType.getPrecision(), decimalType.getScale());
            case ARRAY:
                return toFlinkArray(value, (ArrayType) type);
            case MAP:
                return toFlinkMap(value, (MapType) type);
            default:
                return value;
        }
    }

    private static GenericArrayData toFlinkArray(Object value, ArrayType type) {
        List<?> elements = (List<?>) value;
        Object[] converted = new Object[elements.size()];
        for (int i = 0; i < elements.size(); i++) {
            converted[i] = toFlinkValue(elements.get(i), type.getElementType());
        }
        return new GenericArrayData(converted);
    }

    private static GenericMapData toFlinkMap(Object value, MapType type) {
        Map<Object, Object> converted = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
            converted.put(
                    toFlinkValue(entry.getKey(), type.getKeyType()),
                    toFlinkValue(entry.getValue(), type.getValueType()));
        }
        return new GenericMapData(converted);
    }

    public static Object typeConversion(LogicalType fieldType, RowData rowData, int index) {
        if (rowData.isNullAt(index)) {
            return null;
        }

        switch (fieldType.getTypeRoot()) {
            case BOOLEAN:
                return rowData.getBoolean(index);
            case TINYINT:
                return rowData.getByte(index);
            case SMALLINT:
                return rowData.getShort(index);
            case INTEGER:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
                return rowData.getInt(index);
            case BIGINT:
                return rowData.getLong(index);
            case FLOAT:
                return rowData.getFloat(index);
            case DOUBLE:
                return rowData.getDouble(index);
            case CHAR:
            case VARCHAR:
                return rowData.getString(index).toString();
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return rowData.getTimestamp(index, LogicalTypeChecks.getPrecision(fieldType)).getMillisecond();
            case DECIMAL:
                DecimalType decimalType = (DecimalType) fieldType;
                return rowData.getDecimal(index, decimalType.getPrecision(), decimalType.getScale()).toBigDecimal();
            case ARRAY:
                return toJavaArray(rowData.getArray(index), ((ArrayType) fieldType).getElementType());
            default:
                throw new UnsupportedOperationException("Unsupported type: " + fieldType);
        }
    }

    private static List<Object> toJavaArray(ArrayData array, LogicalType elementType) {
        ArrayData.ElementGetter getter = arrayElementGetter(elementType);
        List<Object> values = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            Object value = array.isNullAt(i) ? null : getter.getElementOrNull(array, i);
            if (value instanceof StringData) {
                value = value.toString();
            } else if (value instanceof TimestampData) {
                value = ((TimestampData) value).getMillisecond();
            }
            values.add(value);
        }
        return values;
    }

    private static ArrayData.ElementGetter arrayElementGetter(LogicalType type) {
        switch (type.getTypeRoot()) {
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case CHAR:
            case VARCHAR:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return ArrayData.createElementGetter(type);
            default:
                // Empty arrays and null elements are accepted without reading a value.
                return (array, index) -> {
                    throw new UnsupportedOperationException("Unsupported array element type: " + type);
                };
        }
    }
}
