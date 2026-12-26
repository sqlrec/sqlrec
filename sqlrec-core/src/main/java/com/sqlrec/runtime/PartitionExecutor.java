package com.sqlrec.runtime;

import com.google.common.collect.Lists;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.sql.parser.SqlGetVariable;
import com.sqlrec.utils.ExecutorServiceUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

/** Executes one bindable once per partition and merges the successful results. */
final class PartitionExecutor {
    private static final Logger log = LoggerFactory.getLogger(PartitionExecutor.class);

    private final String tableName;
    private final SqlNode sizeNode;

    PartitionExecutor(String tableName, SqlNode sizeNode) {
        this.tableName = tableName;
        this.sizeNode = sizeNode;
    }

    Enumerable<Object[]> execute(
            ExecuteContextImpl context,
            BindableInterface bindable
    ) {
        CalciteSchema schema = context.getSchema();
        var input = schema.getTable(tableName, false);
        if (input == null || !(input.getTable() instanceof CacheTable table)) {
            throw new IllegalArgumentException("PARTITION BY requires a cache table: " + tableName);
        }
        List<Object[]> rows = table.scan(null).into(new ArrayList<>());
        int size = resolveSize(context);
        // Non-positive SIZE runs once, even for an empty table.
        var partitions = size > 0 ? Lists.partition(rows, size) : List.of(rows);
        var metrics = new ExecutionMetrics(context);
        metrics.recordPartitions(partitions.size(), rows.size());
        Map<String, CacheTable> shared = partitions.isEmpty() ? Map.of() : sharedTables(schema, input.name);
        ExecuteContextImpl partitionContext = context.child();
        List<CompletableFuture<List<Object[]>>> futures = new ArrayList<>(partitions.size());
        for (var partition : partitions) {
            futures.add(ExecutorServiceUtils.submit(() -> {
                CalciteSchema partitionSchema = CalciteSchemaFactory.createCalciteSchema();
                shared.forEach(partitionSchema::add);
                // The local parameter name can differ from the table name seen by Java functions.
                partitionSchema.add(input.name, CacheTable.fromRows(
                        table.getTableName(), partition, table.getDataFields()));
                return metrics.measurePartition(
                        () -> executePartition(partitionContext.child(partitionSchema), bindable));
            }));
        }
        return metrics.measureMerge(() -> merge(context, partitionContext, futures, partitions));
    }

    private static List<Object[]> executePartition(ExecuteContextImpl child, BindableInterface bindable) {
        try {
            if (child.isCancelled()) {
                throw new CancellationException("partition execution cancelled before start");
            }
            var result = bindable.bind(child);
            // Lazy failures also belong to this partition and cancel only its scope.
            return result == null ? List.of() : result.toList();
        } catch (Throwable failure) {
            child.cancel();
            throw failure;
        }
    }

    private Enumerable<Object[]> merge(
            ExecuteContextImpl context,
            ExecuteContextImpl partitionContext,
            List<CompletableFuture<List<Object[]>>> futures,
            List<List<Object[]>> partitions
    ) {
        boolean ignoreFailures = SqlRecConfigs.IGNORE_PARTITION_EXCEPTION
                .getValueWithEnvFallback(context.getVariables());
        if (!ignoreFailures) {
            try {
                ExecutorServiceUtils.awaitAll(partitionContext, futures);
            } catch (RuntimeException failure) {
                throw new RuntimeException("Partition execution failed", ExecutorServiceUtils.unwrap(failure));
            }
        }
        List<Object[]> merged = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();
        long discardedRows = 0;

        for (int i = 0; i < futures.size(); i++) {
            try {
                merged.addAll(futures.get(i).get());
            } catch (InterruptedException interruption) {
                ExecutorServiceUtils.cancel(partitionContext, futures);
                Thread.currentThread().interrupt();
                throw new RuntimeException("Partition execution interrupted", interruption);
            } catch (Exception exception) {
                Throwable failure = ExecutorServiceUtils.unwrap(exception);
                if (!ignoreFailures || context.isCancelled() || partitionContext.isCancelled()
                        || failure instanceof InterruptedException || failure instanceof Error) {
                    ExecutorServiceUtils.cancel(partitionContext, futures);
                    throw new RuntimeException("Partition execution failed", failure);
                }
                failures.add(failure);
                discardedRows += partitions.get(i).size();
                log.warn("[{}] partition {}/{} execution failed and its result is discarded: {}",
                        context.getLogId(), i + 1, futures.size(), failure.getMessage(), failure);
            }
        }

        if (!failures.isEmpty() && failures.size() == futures.size()) {
            ExecutorServiceUtils.cancel(partitionContext, futures);
            RuntimeException allFailed = new RuntimeException(
                    "All " + failures.size() + " partition executions failed", failures.get(0));
            failures.stream().skip(1).forEach(allFailed::addSuppressed);
            throw allFailed;
        }
        ExecutionMetrics.recordDiscarded(context, failures.size(), discardedRows);
        return Linq4j.asEnumerable(merged);
    }

    private static Map<String, CacheTable> sharedTables(CalciteSchema schema, String partitionName) {
        Map<String, CacheTable> shared = new HashMap<>();
        for (String name : schema.getTableNames()) {
            if (name.equals(partitionName)) {
                continue;
            }
            var entry = schema.getTable(name, true);
            if (entry != null && entry.getTable() instanceof CacheTable table) {
                shared.put(name, table);
            }
        }
        return shared;
    }

    private int resolveSize(ExecuteContext context) {
        if (sizeNode instanceof SqlLiteral literal) {
            return literal.intValue(false);
        }
        SqlGetVariable variable = (SqlGetVariable) sizeNode;
        String variableName = RuntimeValueResolver.variableName(variable);
        String value = RuntimeValueResolver.resolveVariable(variable, context,
                RuntimeValueResolver.MissingValuePolicy.NULL_ONLY);
        if (value == null) {
            throw new RuntimeException("cant get partition size from variable: " + variableName);
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException exception) {
            throw new RuntimeException(
                    "Invalid partition size from variable '" + variableName + "': '" + value + "'",
                    exception);
        }
    }
}
