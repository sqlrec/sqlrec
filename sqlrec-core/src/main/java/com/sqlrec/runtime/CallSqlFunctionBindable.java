package com.sqlrec.runtime;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.DataTypeUtils;
import com.sqlrec.runtime.SqlFunctionBindable.InputTable;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.SchemaUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.schema.Table;

import java.util.*;

public class CallSqlFunctionBindable extends BindableInterface {
    private final SqlFunctionBindable callee;
    private final List<String> inputTables;
    private final List<InputTable> tablePlaceholders;
    private final BindableInterface executionProxy;

    public CallSqlFunctionBindable(List<String> inputTables, SqlFunctionBindable callee) {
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
        List<CacheTable> resolvedInputs = resolveInputTables(context.getSchema());

        CalciteSchema calleeSchema = CalciteSchemaFactory.createCalciteSchema();
        ExecuteContextImpl calleeContext = context.child(calleeSchema);
        for (int i = 0; i < resolvedInputs.size(); i++) {
            calleeSchema.add(tablePlaceholders.get(i).name(), resolvedInputs.get(i));
        }

        return executionProxy.bind(calleeContext);
    }

    public void checkInputTable(CalciteSchema schema) {
        resolveInputTables(schema);
    }

    private List<CacheTable> resolveInputTables(CalciteSchema schema) {
        List<CacheTable> resolvedInputs = new ArrayList<>(tablePlaceholders.size());
        for (int i = 0; i < tablePlaceholders.size(); i++) {
            String inputTable = inputTables.get(i);
            Table table = SchemaUtils.getTableObj(schema, inputTable);
            if (table == null) {
                throw new RuntimeException("function input table not found: " + inputTable);
            }
            if (!(table instanceof CacheTable cacheTable)) {
                throw new RuntimeException("only support cache table as function input table now, " +
                        "but got: " + table.getClass().getName() + " for table: " + inputTable);
            }
            DataTypeUtils.checkTableSchemaCompatible(tablePlaceholders.get(i).fields(), cacheTable.getDataFields());
            resolvedInputs.add(cacheTable);
        }
        return resolvedInputs;
    }

    @Override
    public List<RelDataTypeField> getReturnDataFields() {
        return callee.getReturnDataFields();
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
