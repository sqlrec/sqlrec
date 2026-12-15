package com.sqlrec.runtime;

import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.utils.ExecutorServiceUtils;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.TopologicalSortUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.StringUtils;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** A compiled SQL function with a fixed statement list and dependency plan. */
public class SqlFunctionBindable extends BindableInterface {
    public record InputTable(String name, List<RelDataTypeField> fields) {
        public InputTable {
            fields = List.copyOf(fields);
        }
    }

    private final List<InputTable> inputTables;
    private final List<BindableInterface> bindableList;
    private final List<RelDataTypeField> returnDataFields;
    private final Set<String> readTables;
    private final Set<String> writeTables;
    private final TopologicalSortUtils.DependencyPlan dependencyPlan;
    private final Map<String, String> allDependSqlFunctionMap; // function name to call path

    public SqlFunctionBindable(
            String name,
            List<InputTable> inputTables,
            List<BindableInterface> bindableList,
            List<RelDataTypeField> returnDataFields
    ) throws Exception {
        setName(Objects.requireNonNull(name, "name"));
        this.inputTables = List.copyOf(inputTables);
        this.bindableList = List.copyOf(bindableList);
        this.returnDataFields = returnDataFields == null ? null : List.copyOf(returnDataFields);
        this.readTables = Set.copyOf(getAccessTables(this.bindableList, BindableInterface::getReadTables));
        this.writeTables = Set.copyOf(getAccessTables(this.bindableList, BindableInterface::getWriteTables));
        this.dependencyPlan = TopologicalSortUtils.topologicalSort(this.bindableList);
        this.allDependSqlFunctionMap = collectDependencyPaths(name);

        // Mark structural UNION sources at compile time. Whether recovery is enabled is
        // evaluated from the execution context, so request-level SET values take effect.
        initExceptionIgnore();
    }

    @Override
    public Enumerable<Object[]> bind(CalciteSchema schema, ExecuteContext context) {
        ExecuteContextImpl functionContext = ((ExecuteContextImpl) context).createFunctionContext();
        try {
            if (SqlRecConfigs.PARALLELISM_EXEC.getValue()) {
                execInParallel(schema, functionContext);
            } else {
                for (BindableInterface bindable : bindableList) {
                    if (functionContext.hasReturnedFromFunction()) {
                        break;
                    }
                    bindable.bind(schema, functionContext);
                }
            }
        } catch (Throwable e) {
            // stop nested async tasks still running inside this function (timeout branches within nodes, partitions, async calls, etc.)
            functionContext.cancel();
            throw e;
        }

        if (functionContext.hasReturnedFromFunction()) {
            return functionContext.getFunctionReturnResult();
        }
        throw new IllegalStateException("SQL function completed without executing a RETURN statement");
    }

    private void execInParallel(CalciteSchema schema, ExecuteContextImpl context) {
        Map<Integer, CompletableFuture<Enumerable<Object[]>>> bindFutures = new HashMap<>();
        for (int bindableIndex : dependencyPlan.executionOrder()) {
            BindableInterface bindable = bindableList.get(bindableIndex);
            var dependencies = dependencyPlan.dependencies().get(bindableIndex).stream().map(bindFutures::get).toList();
            var bindFuture = ExecutorServiceUtils.submitAfter(
                    dependencies, () -> bindUnlessReturned(bindable, schema, context));
            bindFuture.whenComplete((result, ex) -> {
                if (ex != null) {
                    context.cancel();
                }
            });
            bindFutures.put(bindableIndex, bindFuture);
        }

        ExecutorServiceUtils.awaitAll(context, bindFutures.values());
    }

    private Enumerable<Object[]> bindUnlessReturned(
            BindableInterface bindable,
            CalciteSchema schema,
            ExecuteContextImpl context
    ) {
        if (context.hasReturnedFromFunction()) {
            return null;
        }
        return bindable.bind(schema, context);
    }

    @Override
    public List<RelDataTypeField> getReturnDataFields() {
        return returnDataFields;
    }

    @Override
    public boolean isParallelizable() {
        for (BindableInterface bindable : bindableList) {
            if (!bindable.isParallelizable()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean isTimeoutAble(CalciteSchema schema, ExecuteContext context) {
        return false;
    }

    @Override
    public Set<String> getReadTables() {
        return readTables;
    }

    @Override
    public Set<String> getWriteTables() {
        return writeTables;
    }

    private Set<String> getAccessTables(
            List<BindableInterface> bindableList,
            Function<BindableInterface, Set<String>> tableFunction
    ) {
        Set<String> resultTables = new HashSet<>();
        Set<String> cacheTableNames = new HashSet<>();
        for (BindableInterface bindable : bindableList) {
            if (StringUtils.isNotEmpty(bindable.getCacheTableName())) {
                cacheTableNames.add(NodeUtils.normalizeTableName(bindable.getCacheTableName()));
            }
            for (String tableName : tableFunction.apply(bindable)) {
                String normalizedName = NodeUtils.normalizeTableName(tableName);
                if (!cacheTableNames.contains(normalizedName)) {
                    resultTables.add(normalizedName);
                }
            }
        }
        return resultTables;
    }

    public List<InputTable> getInputTables() {
        return inputTables;
    }

    public List<BindableInterface> getBindableList() {
        return bindableList;
    }

    public Map<Integer, Set<Integer>> getBindableDependency() {
        return dependencyPlan.dependencies();
    }

    public Set<String> getDependencySqlFunctions() {
        Set<String> dependencies = new HashSet<>();
        for (BindableInterface bindable : bindableList) {
            for (String name : bindable.getDependencySqlFuncName()) {
                if (StringUtils.isNotEmpty(name)) {
                    dependencies.add(name);
                }
            }
        }
        return dependencies;
    }

    public Map<String, String> getAllDependSqlFunctionMap() {
        return allDependSqlFunctionMap;
    }

    private Map<String, String> collectDependencyPaths(String functionName) throws Exception {
        Map<String, String> paths = new HashMap<>();

        for (BindableInterface bindable : bindableList) {
            for (String directDependency : bindable.getDependencySqlFuncName()) {
                if (StringUtils.isEmpty(directDependency)) {
                    continue;
                }
                paths.put(directDependency, directDependency);
                Map<String, String> transitiveDependencies = bindable.getAllDependSqlFunctionMap();
                for (Map.Entry<String, String> entry : transitiveDependencies.entrySet()) {
                    paths.putIfAbsent(entry.getKey(), directDependency + "->" + entry.getValue());
                }
            }
        }

        if (paths.containsKey(functionName)) {
            throw new Exception("Sql function " + functionName + " has circular dependency: " +
                    paths.get(functionName));
        }
        return Map.copyOf(paths);
    }

    private void initExceptionIgnore() {
        Set<Integer> unionSources = TopologicalSortUtils.findRecoverableUnionSources(bindableList);
        for (int i = 0; i < bindableList.size(); i++) {
            bindableList.get(i).setIgnoreException(unionSources.contains(i));
        }
    }
}
