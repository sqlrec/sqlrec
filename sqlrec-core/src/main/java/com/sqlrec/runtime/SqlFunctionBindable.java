package com.sqlrec.runtime;

import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.utils.ExecutorServiceUtils;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.TopologicalSortUtils;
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
    private final boolean parallelizable;
    private final TopologicalSortUtils.DependencyPlan dependencyPlan;
    private final Map<String, String> dependencyPaths;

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
        this.readTables = externalTables(BindableInterface::getReadTables);
        this.writeTables = externalTables(BindableInterface::getWriteTables);
        this.parallelizable = this.bindableList.stream().allMatch(BindableInterface::isParallelizable);
        this.dependencyPlan = TopologicalSortUtils.topologicalSort(this.bindableList);
        this.dependencyPaths = collectDependencyPaths(name);

        // Mark structural UNION sources at compile time. Whether recovery is enabled is
        // evaluated from the execution context, so request-level SET values take effect.
        initExceptionIgnore();
    }

    @Override
    public Enumerable<Object[]> bind(ExecuteContextImpl context) {
        ExecuteContextImpl functionContext = context.enterFunction(getName());
        try {
            if (SqlRecConfigs.PARALLELISM_EXEC.getValue()) {
                execInParallel(functionContext);
            } else {
                for (BindableInterface bindable : bindableList) {
                    if (functionContext.hasReturnedFromFunction()) {
                        break;
                    }
                    bindable.bind(functionContext);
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

    private void execInParallel(ExecuteContextImpl context) {
        Map<Integer, CompletableFuture<Void>> tasks = new HashMap<>();
        for (int index : dependencyPlan.executionOrder()) {
            var statement = bindableList.get(index);
            var dependencies = dependencyPlan.dependencies().get(index).stream().map(tasks::get).toList();
            long scheduled = System.nanoTime();
            var task = ExecutorServiceUtils.runAfter(dependencies, () -> {
                if (!context.hasReturnedFromFunction()) {
                    ExecutionMetrics.recordWait(context, statement.getName(), scheduled);
                    statement.bind(context);
                }
            });
            task.whenComplete((ignored, failure) -> {
                if (failure != null) {
                    context.cancel();
                }
            });
            tasks.put(index, task);
        }
        ExecutorServiceUtils.awaitAll(context, tasks.values());
    }

    @Override
    public List<RelDataTypeField> getReturnDataFields() {
        return returnDataFields;
    }

    @Override
    public boolean isParallelizable() {
        return parallelizable;
    }

    @Override
    public boolean isTimeoutAble(ExecuteContextImpl context) {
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

    private Set<String> externalTables(Function<BindableInterface, Set<String>> access) {
        Set<String> locals = new HashSet<>();
        for (InputTable input : inputTables) {
            locals.add(NodeUtils.normalizeTableName(input.name()));
        }

        Set<String> external = new HashSet<>();
        for (var statement : bindableList) {
            String cache = statement.getCacheTableName();
            if (StringUtils.isNotEmpty(cache)) {
                locals.add(NodeUtils.normalizeTableName(cache));
            }
            for (String table : access.apply(statement)) {
                String name = NodeUtils.normalizeTableName(table);
                if (!locals.contains(name)) {
                    external.add(name);
                }
            }
        }
        return Set.copyOf(external);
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

    @Override
    public List<SqlFunctionBindable> directCallees() {
        return bindableList.stream().flatMap(statement -> statement.directCallees().stream()).toList();
    }

    public Map<String, String> dependencyPaths() {
        return dependencyPaths;
    }

    private Map<String, String> collectDependencyPaths(String functionName) throws Exception {
        Map<String, String> paths = new HashMap<>();

        for (SqlFunctionBindable callee : directCallees()) {
            String name = callee.getName();
            paths.put(name, name);
            callee.dependencyPaths().forEach((target, path) ->
                    paths.putIfAbsent(target, name + "->" + path));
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
