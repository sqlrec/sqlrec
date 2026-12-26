package com.sqlrec.udf.udtf;

import com.sqlrec.common.utils.JsonRows;
import com.sqlrec.udf.inference.PredictionClient;
import com.sqlrec.udf.inference.PredictionResult;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.FunctionDefinition;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.ArgumentCount;
import org.apache.flink.table.types.inference.ArgumentTypeStrategy;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.InputTypeStrategy;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.Signature;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.inference.TypeStrategies;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.types.Row;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Batches model requests across eval calls and returns buffered inputs with predictions.
 * Use with bounded, append-only input and INNER LATERAL TABLE, selecting row fields
 * only from the returned maps. Flink associates all rows emitted by a batch with
 * the current outer row, not their original outer rows: do not project outer row
 * fields, filter results using outer row fields, or use LEFT LATERAL JOIN.
 * Filter source rows before this function. The final partial batch is emitted by
 * finish(); an unbounded idle stream does not flush a partial batch automatically.
 */
public class BatchCallServiceUDTF extends TableFunction<Row> {
    private static final String OUTPUT_TYPE = "ROW<"
            + "long_map MAP<STRING, BIGINT>, "
            + "double_map MAP<STRING, DOUBLE>, "
            + "string_map MAP<STRING, STRING>, "
            + "long_array_map MAP<STRING, ARRAY<BIGINT>>, "
            + "double_array_map MAP<STRING, ARRAY<DOUBLE>>, "
            + "string_array_map MAP<STRING, ARRAY<STRING>>>";

    private List<Map<String, Object>> buffer;
    private int batchSize;
    private String serviceUrl;
    private transient BatchPredictionClient predictionClient;

    public BatchCallServiceUDTF() {
    }

    BatchCallServiceUDTF(BatchPredictionClient predictionClient) {
        this.predictionClient = predictionClient;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        buffer = new ArrayList<>();
        batchSize = 0;
        serviceUrl = null;
        if (predictionClient == null) {
            predictionClient = PredictionClient.getDefault()::predict;
        }
    }

    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        ArgumentTypeStrategy stringType = InputTypeStrategies.explicit(DataTypes.STRING());
        ArgumentTypeStrategy intType = InputTypeStrategies.explicit(DataTypes.INT());
        ArgumentTypeStrategy firstFieldName = InputTypeStrategies.and(stringType,
                InputTypeStrategies.constraint("field name/value pairs", types -> types.size() % 2 == 0));
        InputTypeStrategy arguments = InputTypeStrategies.or(
                InputTypeStrategies.sequence(stringType, intType, InputTypeStrategies.logical(LogicalTypeRoot.ROW)),
                InputTypeStrategies.varyingSequence(stringType, intType, firstFieldName,
                        InputTypeStrategies.ANY, InputTypeStrategies.ANY));
        return TypeInference.newBuilder()
                .inputTypeStrategy(deferUnresolvedOperandTypes(arguments))
                .outputTypeStrategy(TypeStrategies.explicit(typeFactory.createDataType(OUTPUT_TYPE)))
                .build();
    }

    private static InputTypeStrategy deferUnresolvedOperandTypes(InputTypeStrategy strategy) {
        return new InputTypeStrategy() {
            @Override
            public ArgumentCount getArgumentCount() {
                return strategy.getArgumentCount();
            }

            @Override
            public List<Signature> getExpectedSignatures(FunctionDefinition definition) {
                return strategy.getExpectedSignatures(definition);
            }

            @Override
            public Optional<List<DataType>> inferInputTypes(CallContext context, boolean throwOnFailure) {
                try {
                    return strategy.inferInputTypes(context, throwOnFailure);
                } catch (UnsupportedOperationException unresolvedOperand) {
                    // Flink 1.19 can probe CAST(ROW(...)) before Calcite validates the inner ROW.
                    if (throwOnFailure) {
                        throw unresolvedOperand;
                    }
                    return Optional.empty();
                }
            }
        };
    }

    public void eval(String requestedServiceUrl, Integer requestedBatchSize, Row input) {
        configureBatch(requestedServiceUrl, requestedBatchSize);
        addRow(parseInputRow(input));
    }

    public void eval(String requestedServiceUrl, Integer requestedBatchSize, Object... fieldNameValuePairs) {
        configureBatch(requestedServiceUrl, requestedBatchSize);
        addRow(parseFieldNameValuePairs(fieldNameValuePairs));
    }

    private void addRow(Map<String, Object> row) {
        // Delayed outputs retain their original fields in these maps, but not
        // their original Flink lateral association. See the class usage restrictions.
        buffer.add(row);

        if (buffer.size() >= batchSize) {
            processBatch();
        }
    }

    @Override
    public void finish() {
        processBatch();
    }

    private void configureBatch(String requestedServiceUrl, Integer requestedBatchSize) {
        if (requestedServiceUrl == null || requestedServiceUrl.isBlank()) {
            throw new IllegalArgumentException("serviceUrl must not be empty");
        }
        if (requestedBatchSize == null || requestedBatchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }

        if (this.serviceUrl == null) {
            this.serviceUrl = requestedServiceUrl;
        } else if (!this.serviceUrl.equals(requestedServiceUrl)) {
            throw new IllegalArgumentException("serviceUrl must remain constant for one function instance");
        }
        if (this.batchSize == 0) {
            this.batchSize = requestedBatchSize;
        } else if (this.batchSize != requestedBatchSize) {
            throw new IllegalArgumentException("batchSize must remain constant for one function instance");
        }
    }

    private static Map<String, Object> parseInputRow(Row input) {
        if (input == null) {
            throw new IllegalArgumentException("input ROW must not be null");
        }
        Set<String> fieldNames = input.getFieldNames(true);
        if (fieldNames == null) {
            throw new IllegalArgumentException("input ROW must declare field names");
        }
        Map<String, Object> row = new LinkedHashMap<>();
        for (String fieldName : fieldNames) {
            row.put(fieldName, input.getField(fieldName));
        }
        return row;
    }

    private static Map<String, Object> parseFieldNameValuePairs(Object[] pairs) {
        if (pairs == null || pairs.length == 0 || pairs.length % 2 != 0) {
            throw new IllegalArgumentException("Expected at least one (fieldName, value) pair");
        }
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            if (!(pairs[i] instanceof String)) {
                throw new IllegalArgumentException("Field name for pair " + (i / 2 + 1) + " must be a String");
            }
            row.put((String) pairs[i], pairs[i + 1]);
        }
        return row;
    }

    private void processBatch() {
        if (buffer.isEmpty()) {
            return;
        }

        try {
            String jsonData = JsonRows.encodeRows(buffer);
            Map<String, Object> predictions = predictionClient.call(serviceUrl, jsonData);
            outputResults(predictions);
        } catch (Exception e) {
            throw new RuntimeException("Failed to process batch: " + e.getMessage(), e);
        } finally {
            buffer.clear();
        }
    }

    private void outputResults(Map<String, Object> predictions) {
        PredictionResult result = new PredictionResult(predictions, buffer.size());
        for (int i = 0; i < buffer.size(); i++) {
            result.forEachValue(i, buffer.get(i)::put);
        }
        Map<String, ArrayType> arrayTypes = inferArrayTypes(buffer);

        // Convert the whole batch before emitting any rows.
        List<Row> output = new ArrayList<>(buffer.size());
        for (Map<String, Object> values : buffer) {
            OutputFields fields = new OutputFields();
            for (Map.Entry<String, Object> entry : values.entrySet()) {
                String field = entry.getKey();
                fields.add(field, entry.getValue(), arrayTypes.get(field));
            }
            output.add(fields.toRow());
        }
        output.forEach(this::collect);
    }

    private static Map<String, ArrayType> inferArrayTypes(List<Map<String, Object>> rows) {
        Map<String, ArrayType> arrayTypes = new LinkedHashMap<>();
        for (Map<String, Object> values : rows) {
            for (Map.Entry<String, Object> entry : values.entrySet()) {
                String field = entry.getKey();
                if (arrayTypes.get(field) == ArrayType.DOUBLE) {
                    continue;
                }
                Object value = entry.getValue();
                ArrayType type = arrayType(value);
                if (type == ArrayType.BIGINT && value instanceof List
                        && ((List<?>) value).stream().anyMatch(BatchCallServiceUDTF::isFloatingPoint)) {
                    type = ArrayType.DOUBLE;
                }
                if (type == ArrayType.BIGINT || type == ArrayType.DOUBLE) {
                    arrayTypes.put(field, type);
                } else if (type == ArrayType.STRING) {
                    arrayTypes.putIfAbsent(field, type);
                }
            }
        }
        return arrayTypes;
    }

    private static boolean isInteger(Object value) {
        return value instanceof Long || value instanceof Integer
                || value instanceof Short || value instanceof Byte;
    }

    private static boolean isFloatingPoint(Object value) {
        return value instanceof Double || value instanceof Float;
    }

    private static Long toLong(Object value) {
        if (value instanceof Long) {
            return (Long) value;
        }
        return ((Number) value).longValue();
    }

    private static Double toDouble(Object value) {
        if (value instanceof Double) {
            return (Double) value;
        }
        return ((Number) value).doubleValue();
    }

    private enum ArrayType { BIGINT, DOUBLE, STRING, EMPTY }

    private static ArrayType arrayType(Object value) {
        if (value instanceof Long[] || value instanceof Integer[]) {
            return ArrayType.BIGINT;
        }
        if (value instanceof Double[] || value instanceof Float[]) {
            return ArrayType.DOUBLE;
        }
        if (value instanceof String[]) {
            return ArrayType.STRING;
        }
        if (value instanceof List) {
            List<?> values = (List<?>) value;
            Object first = values.stream().filter(Objects::nonNull).findFirst().orElse(null);
            if (first == null) {
                return ArrayType.EMPTY;
            }
            if (first instanceof String) {
                return ArrayType.STRING;
            }
            if (isInteger(first)) {
                return ArrayType.BIGINT;
            }
            if (isFloatingPoint(first)) {
                return ArrayType.DOUBLE;
            }
        }
        return null;
    }

    private static Double toArrayDouble(String field, Object value) {
        if (isInteger(value)) {
            long integer = ((Number) value).longValue();
            double converted = integer;
            if (converted >= 0x1p63 || (long) converted != integer) {
                throw new IllegalArgumentException("Output array '" + field
                        + "' has an integer that cannot be represented exactly as DOUBLE: " + integer);
            }
        }
        return toDouble(value);
    }

    /** Collects values in the six maps declared by the function's output schema. */
    private static final class OutputFields {
        private final Map<String, Long> longs = new LinkedHashMap<>();
        private final Map<String, Double> doubles = new LinkedHashMap<>();
        private final Map<String, String> strings = new LinkedHashMap<>();
        private final Map<String, Long[]> longArrays = new LinkedHashMap<>();
        private final Map<String, Double[]> doubleArrays = new LinkedHashMap<>();
        private final Map<String, String[]> stringArrays = new LinkedHashMap<>();

        private void add(String key, Object value, ArrayType batchArrayType) {
            if (isInteger(value)) {
                longs.put(key, toLong(value));
            } else if (isFloatingPoint(value)) {
                doubles.put(key, toDouble(value));
            } else if (value instanceof String) {
                strings.put(key, (String) value);
            } else {
                ArrayType type = arrayType(value);
                if (type == ArrayType.BIGINT || type == ArrayType.EMPTY) {
                    type = batchArrayType;
                }
                if (type != null) {
                    addArray(key, value, type);
                }
            }
        }

        private void addArray(String key, Object value, ArrayType type) {
            List<?> elements = value instanceof List ? (List<?>) value : Arrays.asList((Object[]) value);
            switch (type) {
                case BIGINT:
                    longArrays.put(key, value instanceof Long[] ? (Long[]) value : elements.stream()
                            .map(element -> {
                                if (element == null) return null;
                                if (isInteger(element)) return toLong(element);
                                return 0L;
                            }).toArray(Long[]::new));
                    break;
                case DOUBLE:
                    doubleArrays.put(key, value instanceof Double[] ? (Double[]) value : elements.stream()
                            .map(element -> {
                                if (element == null) return null;
                                if (isInteger(element) || isFloatingPoint(element)) return toArrayDouble(key, element);
                                return 0.0;
                            }).toArray(Double[]::new));
                    break;
                case STRING:
                    stringArrays.put(key, value instanceof String[] ? (String[]) value : elements.stream()
                            .map(element -> element == null ? null : element.toString())
                            .toArray(String[]::new));
                    break;
            }
        }

        private Row toRow() {
            return Row.of(longs, doubles, strings, longArrays, doubleArrays, stringArrays);
        }
    }

    @FunctionalInterface
    interface BatchPredictionClient {
        Map<String, Object> call(String serviceUrl, String jsonData);
    }
}
