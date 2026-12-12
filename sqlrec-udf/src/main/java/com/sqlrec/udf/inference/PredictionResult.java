package com.sqlrec.udf.inference;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

/** Validates a columnar model response before any rows are merged. */
public final class PredictionResult {
    private final Map<String, List<?>> columns = new LinkedHashMap<>();

    public PredictionResult(Map<String, Object> predictions, int expectedRows) {
        if (predictions == null) {
            return;
        }
        predictions.forEach((field, value) -> {
            if (!(value instanceof List<?>)) {
                throw new IllegalArgumentException("Prediction column '" + field + "' must be an array of "
                        + expectedRows + " rows, got " + (value == null ? "null" : value.getClass().getSimpleName()));
            }
            List<?> column = (List<?>) value;
            if (column.size() != expectedRows) {
                throw new IllegalArgumentException("Prediction column '" + field + "' has " + column.size()
                        + " rows, expected " + expectedRows);
            }
            columns.put(field, column);
        });
    }

    public Object getValue(String fieldName, int rowIndex) {
        List<?> column = columns.get(fieldName);
        return column == null ? null : column.get(rowIndex);
    }

    public void forEachValue(int rowIndex, BiConsumer<String, Object> consumer) {
        columns.forEach((field, column) -> consumer.accept(field, column.get(rowIndex)));
    }
}
