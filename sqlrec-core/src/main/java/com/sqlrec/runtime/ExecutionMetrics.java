package com.sqlrec.runtime;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.common.internal.utils.ResourceNames;
import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.utils.SchemaUtils;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Execution metrics shared by runtime nodes and JOIN operators. */
public final class ExecutionMetrics {
    private static final MeterRegistry registry = MetricsUtils.getCompositeMeterRegistry();
    private final Tags tags;

    // Snapshot the submitting node's labels once for all its worker tasks.
    ExecutionMetrics(ExecuteContextImpl context) {
        tags = nodeTags(context, context.nodeName);
    }

    private static Tags nodeTags(ExecuteContext context, String name) {
        return MetricsUtils.createTags(context.getVariables(), "name", name);
    }

    public static <T> T measureCompile(String type, MetricsUtils.Task<T, Exception> task) throws Exception {
        return MetricsUtils.measure(Consts.METRICS_COMPILE_DURATION, Tags.of("type", type), task);
    }

    public static void recordFunctionLookup(boolean hit) {
        registry.counter(Consts.METRICS_FUNCTION_CACHE_LOOKUPS, "result", hit ? "hit" : "miss").increment();
    }

    static void recordDynamicCall(ExecuteContextImpl context, String functionName) {
        registry.counter(Consts.METRICS_FUNCTION_DYNAMIC_CALLS,
                "name", context.nodeName, "target", ResourceNames.normalize(functionName)).increment();
    }

    static void recordWait(ExecuteContext context, String name, long scheduled) {
        MetricsUtils.recordDuration(Consts.METRICS_NODE_WAIT_DURATION, nodeTags(context, name), scheduled);
    }

    static void recordInputs(ExecuteContextImpl context, BindableInterface node) {
        for (String input : node.getReadTables()) {
            var table = SchemaUtils.tryGetCacheTable(input, context.getSchema());
            // Never consume a lazy input just to count its rows.
            if (table != null && table.getKnownRowCount() >= 0) {
                Tags tags = nodeTags(context, node.getName()).and("table", input);
                registry.summary(Consts.METRICS_NODE_INPUT_ROWS, tags).record(table.getKnownRowCount());
            }
        }
    }

    static void recordNode(ExecuteContext context, String name, String status, long nanos, long rows, boolean hasResult) {
        Tags tags = nodeTags(context, name);
        Tags outcome = tags.and("outcome", status);
        registry.timer(Consts.METRICS_NODE_EXEC_DURATION, outcome).record(nanos, TimeUnit.NANOSECONDS);
        if ("success".equals(status)) {
            registry.summary(Consts.METRICS_NODE_ROWS, outcome).record(rows);
            if (hasResult && rows == 0) {
                registry.counter(Consts.METRICS_NODE_EMPTY, tags).increment();
            }
        } else if ("cancelled".equals(status)) {
            registry.counter(Consts.METRICS_NODE_CANCELLED, tags.and("phase", "running")).increment();
        }
    }

    static void recordCancelledBeforeStart(ExecuteContext context, String name) {
        registry.counter(Consts.METRICS_NODE_CANCELLED, nodeTags(context, name).and("phase", "before_start")).increment();
    }

    static void recordIgnoredFailure(ExecuteContext context, String name) {
        registry.counter(Consts.METRICS_CACHE_TABLE_IGNORE_EXCEPTION, nodeTags(context, name)).increment();
    }

    static void recordBranch(ExecuteContext context, String name, boolean matched) {
        Tags tags = nodeTags(context, name).and("branch", matched ? "then" : "else");
        registry.counter(Consts.METRICS_IF_CACHE_BRANCH, tags).increment();
    }

    static void recordBranchSkipped(ExecuteContext context, String name) {
        registry.counter(Consts.METRICS_IF_BRANCH_SKIPPED, nodeTags(context, name)).increment();
    }

    static void recordTimein(ExecuteContext context, String name, String reason) {
        registry.counter(Consts.METRICS_IF_TIMEIN_OUTCOME, nodeTags(context, name).and("reason", reason)).increment();
    }

    static void recordFallbackSkipped(ExecuteContext context, String name, String reason) {
        registry.counter(Consts.METRICS_IF_FALLBACK_SKIPPED, nodeTags(context, name).and("reason", reason)).increment();
    }

    static <T> T measureFallback(ExecuteContext context, String name, String reason, Supplier<T> task) {
        Tags tags = nodeTags(context, name).and("reason", reason);
        return MetricsUtils.measure(Consts.METRICS_IF_FALLBACK_DURATION, tags, task::get);
    }

    void recordAsyncSubmitted() {
        registry.counter(Consts.METRICS_ASYNC_SUBMITTED, tags).increment();
    }

    <T> T measureAsync(Supplier<T> task) {
        var active = MetricsUtils.startInFlight(Consts.METRICS_ASYNC_INFLIGHT, tags);
        try {
            return MetricsUtils.measure(Consts.METRICS_ASYNC_EXEC_DURATION, tags, task::get);
        } finally {
            active.decrementAndGet();
        }
    }

    void recordPartitions(int count, int inputRows) {
        registry.summary(Consts.METRICS_PARTITION_COUNT, tags).record(count);
        registry.summary(Consts.METRICS_PARTITION_INPUT_ROWS, tags).record(inputRows);
    }

    <T> T measurePartition(Supplier<T> task) {
        return MetricsUtils.measure(Consts.METRICS_PARTITION_EXEC_DURATION, tags, task::get);
    }

    <T> T measureMerge(Supplier<T> task) {
        return MetricsUtils.measure(Consts.METRICS_PARTITION_MERGE_DURATION, tags, task::get);
    }

    static void recordDiscarded(ExecuteContextImpl context, int count, long rows) {
        if (count == 0) return;
        Tags tags = nodeTags(context, context.nodeName);
        registry.counter(Consts.METRICS_PARTITION_DISCARDED, tags).increment(count);
        registry.counter(Consts.METRICS_PARTITION_DISCARDED_ROWS, tags).increment(rows);
    }

    public static void recordCachedJoin(String table, int keys, Map<Object, List<Object[]>> cached) {
        long found = 0;
        long rows = 0;
        for (var matches : cached.values()) {
            if (!matches.isEmpty()) {
                found++;
                rows += matches.size();
            }
        }
        recordJoinFallback(table, "primary_key", "cache_only", Math.max(0, keys - found), rows);
    }

    public static void recordJoinFallback(String table, String type, String strategy, long failedKeys, long rows) {
        Tags tags = Tags.of("table", Objects.toString(table, ""), "type", type, "strategy", strategy);
        registry.counter(Consts.METRICS_JOIN_FALLBACK, tags).increment();
        registry.counter(Consts.METRICS_JOIN_FAILED_KEYS, tags).increment(failedKeys);
        registry.counter(Consts.METRICS_JOIN_FALLBACK_ROWS, tags).increment(rows);
    }
}
