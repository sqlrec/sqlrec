package com.sqlrec.runtime;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.runtime.SqlFunctionBindable.InputTable;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.SchemaUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.type.RelDataTypeField;

import java.util.*;

public class CallSqlFunctionBindable extends BindableInterface {
    private final SqlFunctionBindable callee;
    private final List<String> inputTables;
    private final List<InputTable> tablePlaceholders;
    private final BindableInterface executionProxy;
    private final List<RelDataTypeField> returnFields;
    private final int[] returnMapping;

    public CallSqlFunctionBindable(List<String> inputTables, SqlFunctionBindable callee) {
        this(inputTables, callee, null);
    }

    CallSqlFunctionBindable(List<String> inputTables, SqlFunctionBindable callee, List<RelDataTypeField> declared) {
        this.returnFields = declared == null ? callee.getReturnDataFields() : DataTypeUtils.nullableLikeFields(declared);
        try {
            this.returnMapping = declared == null ? null
                    : DataTypeUtils.getTableFieldMapping(returnFields, callee.getReturnDataFields());
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("SQL function " + callee.getName()
                    + " return schema does not match LIKE: " + failure.getMessage(), failure);
        }

        if (callee.getInputTables().size() != inputTables.size()) {
            throw new RuntimeException("function input table not match when compile call function: " + callee.getName());
        }

        this.callee = callee;
        this.inputTables = List.copyOf(inputTables);
        this.executionProxy = ProxyAllBindable.wrap(callee);
        this.tablePlaceholders = callee.getInputTables();
    }

    @Override
    public Enumerable<Object[]> bind(ExecuteContextImpl context) {
        CalciteSchema calleeSchema = CalciteSchemaFactory.createCalciteSchema();
        resolveInputTables(context.getSchema(), calleeSchema);
        Enumerable<Object[]> result = executionProxy.bind(context.child(calleeSchema));
        if (returnMapping == null || result == null) {
            return result;
        }
        return result.select(row -> DataTypeUtils.projectRow(row, returnMapping));
    }

    public void checkInputTable(CalciteSchema schema) {
        resolveInputTables(schema, null);
    }

    private void resolveInputTables(CalciteSchema schema, CalciteSchema calleeSchema) {
        for (int i = 0; i < tablePlaceholders.size(); i++) {
            CacheTable cacheTable = SchemaUtils.getCacheTable(inputTables.get(i), schema);
            InputTable parameter = tablePlaceholders.get(i);
            if (calleeSchema == null) {
                DataTypeUtils.checkTableSchemaCompatible(parameter.fields(), cacheTable.getDataFields());
            } else {
                calleeSchema.add(parameter.name(), DataTypeUtils.adaptInputTable(cacheTable, parameter.fields()));
            }
        }
    }

    @Override
    public List<RelDataTypeField> getReturnDataFields() {
        return returnFields;
    }

    @Override
    public boolean isParallelizable() {
        return callee.isParallelizable();
    }

    @Override
    public boolean isTimeoutAble(ExecuteContextImpl context) {
        return callee.isTimeoutAble(context);
    }

    @Override
    public Set<String> getReadTables() {
        Set<String> readTables = new HashSet<>(callee.getReadTables());
        inputTables.stream().map(NodeUtils::normalizeTableName).forEach(readTables::add);
        return readTables;
    }

    @Override
    public Set<String> getWriteTables() {
        return callee.getWriteTables();
    }

    @Override
    public List<SqlFunctionBindable> directCallees() {
        return List.of(callee);
    }
}
