package com.sqlrec.runtime;

import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.runtime.SqlFunctionBindable.InputTable;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.utils.NodeUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.schema.Table;

import java.util.*;
import java.util.stream.Collectors;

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
        this.inputTables = inputTables;
        this.executionProxy = ProxyAllBindable.wrap(callee);
        this.tablePlaceholders = callee.getInputTables();
    }

    @Override
    public Enumerable<Object[]> bind(CalciteSchema schema, ExecuteContext context) {
        List<CacheTable> resolvedInputs = resolveInputTables(schema);

        if (!(context instanceof ExecuteContextImpl)) {
            throw new RuntimeException("function call context must be ExecuteContextImpl");
        }
        CalciteSchema calleeSchema = CalciteSchemaFactory.createCalciteSchema();
        ExecuteContextImpl calleeContext = ((ExecuteContextImpl) context).child(calleeSchema);
        calleeContext.addFunNameToStack(callee.getName());
        for (int i = 0; i < resolvedInputs.size(); i++) {
            calleeSchema.add(tablePlaceholders.get(i).name(), resolvedInputs.get(i));
        }

        return executionProxy.bind(calleeSchema, calleeContext);
    }

    public void checkInputTable(CalciteSchema schema) {
        resolveInputTables(schema);
    }

    private List<CacheTable> resolveInputTables(CalciteSchema schema) {
        List<CacheTable> resolvedInputs = new ArrayList<>(tablePlaceholders.size());
        for (int i = 0; i < tablePlaceholders.size(); i++) {
            String inputTable = inputTables.get(i);
            CalciteSchema.TableEntry inputTableEntry = schema.getTable(inputTable, false);
            if (inputTableEntry == null) {
                throw new RuntimeException("function input table not found: " + inputTable);
            }
            Table inputTableObj = inputTableEntry.getTable();

            // only support cache table can be input table now
            if (inputTableObj instanceof CacheTable) {
                CacheTable cacheTable = (CacheTable) inputTableObj;
                List<RelDataTypeField> desiredFields = tablePlaceholders.get(i).fields();
                List<RelDataTypeField> givenFields = cacheTable.getDataFields();
                DataTypeUtils.checkTableSchemaCompatible(desiredFields, givenFields);
                resolvedInputs.add(cacheTable);
            } else {
                throw new RuntimeException("only support cache table as function input table now, " +
                        "but got: " + inputTableObj.getClass().getName() + " for table: " + inputTable);
            }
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
    public boolean isTimeoutAble(CalciteSchema schema, ExecuteContext context) {
        return callee.isTimeoutAble(schema, context);
    }

    @Override
    public Set<String> getReadTables() {
        Set<String> readTables = new HashSet<>(callee.getReadTables());
        // Remove callee-local names before adding caller inputs: an actual argument
        // may have the same name as any of the callee's parameters.
        readTables.removeAll(getPlaceholdersTableNames());
        inputTables.stream().map(NodeUtils::normalizeTableName).forEach(readTables::add);
        return readTables;
    }

    @Override
    public Set<String> getWriteTables() {
        Set<String> writeTables = new HashSet<>(callee.getWriteTables());
        writeTables.removeAll(getPlaceholdersTableNames());
        return writeTables;
    }

    private List<String> getPlaceholdersTableNames() {
        return tablePlaceholders.stream()
                .map(InputTable::name)
                .map(NodeUtils::normalizeTableName)
                .collect(Collectors.toList());
    }

    @Override
    public List<SqlFunctionBindable> directCallees() {
        return List.of(callee);
    }
}
