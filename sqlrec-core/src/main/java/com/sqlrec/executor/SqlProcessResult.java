package com.sqlrec.executor;

import com.sqlrec.common.internal.utils.RowTransformUtils;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

public class SqlProcessResult implements AutoCloseable {
    private Enumerable<Object[]> enumerable;
    private final List<RelDataTypeField> fields;

    public SqlProcessResult() {
        this(null, null);
    }

    public SqlProcessResult(Enumerable<Object[]> enumerable, List<RelDataTypeField> fields) {
        this.enumerable = enumerable;
        this.fields = fields;
    }

    public static SqlProcessResult msg(String msg, String fieldName) {
        return new SqlProcessResult(RowTransformUtils.getMsgEnumerable(msg), DataTypeUtils.getStringTypeField(fieldName));
    }

    public static SqlProcessResult of(Enumerable<Object[]> enumerable, List<RelDataTypeField> fields) {
        return new SqlProcessResult(enumerable, fields);
    }

    public static SqlProcessResult stringList(List<String> list, String fieldName) {
        return new SqlProcessResult(RowTransformUtils.convertListToEnumerable(list), DataTypeUtils.getStringTypeField(fieldName));
    }

    public static SqlProcessResult tableTypeDesc(List<RelDataTypeField> dataFields) {
        Enumerable<Object[]> enumerable = Linq4j.asEnumerable(dataFields.stream()
                .map(field -> new Object[]{field.getName(), field.getType().toString()})
                .collect(Collectors.toList()));
        List<RelDataTypeField> resultFields = DataTypeUtils.getStringTypeFieldList(
                Arrays.asList("name", "type")
        );
        return new SqlProcessResult(enumerable, resultFields);
    }

    /** Borrows the rows without transferring ownership. */
    public synchronized Enumerable<Object[]> getEnumerable() {
        return enumerable;
    }

    /** Transfers the rows to the caller. Returns null if absent, already taken or closed. */
    public synchronized Enumerable<Object[]> takeRows() {
        var rows = enumerable;
        enumerable = null;
        return rows;
    }

    public List<RelDataTypeField> getFields() {
        return fields;
    }

    public boolean isCompleted() {
        return true;
    }

    public void awaitCompletion(long timeoutMillis) throws InterruptedException, ExecutionException, TimeoutException {
        // Ordinary SQL has already completed when its result is returned.
    }

    @Override
    public synchronized void close() {
        enumerable = null;
    }
}
