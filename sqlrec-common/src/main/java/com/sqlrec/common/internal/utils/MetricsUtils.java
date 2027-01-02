package com.sqlrec.common.internal.utils;

import com.github.benmanes.caffeine.cache.Cache;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.core.instrument.search.Search;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import java.util.function.ToDoubleFunction;
import java.util.function.ToLongFunction;

/** Process-wide metrics policy; request variables supply values, never the tag schema. */
public final class MetricsUtils {
    private static final Logger log = LoggerFactory.getLogger(MetricsUtils.class);
    private static final List<String> BUSINESS_KEYS = parseKeys(SqlRecConfigs.METRICS_TAG_KEYS.getValue());
    private static final Set<String> HISTOGRAM_NODES = new HashSet<>(
            parseList(SqlRecConfigs.METRICS_HISTOGRAM_NODES.getValue()));
    private static final AtomicBoolean registrationWarningLogged = new AtomicBoolean();
    private static final CompositeMeterRegistry composite = new CompositeMeterRegistry();

    // Gauges observe weak references. Keep one counter per bounded tag set for the registry lifetime.
    private static final Map<Map.Entry<String, Tags>, AtomicInteger> active = new ConcurrentHashMap<>();

    private MetricsUtils() {
    }

    public static CompositeMeterRegistry getCompositeMeterRegistry() {
        return composite;
    }

    public static AtomicInteger startInFlight(String metric, Tags tags) {
        AtomicInteger count = active.computeIfAbsent(Map.entry(metric, tags),
                key -> composite.gauge(metric, tags, new AtomicInteger()));
        count.incrementAndGet();
        return count;
    }

    @FunctionalInterface
    public interface Task<T, E extends Exception> {
        T run() throws E;
    }

    /** Record a completed operation, preserving checked exceptions and their original types. */
    public static <T, E extends Exception> T measure(String metric, Tags tags, Task<T, E> task) throws E {
        long start = System.nanoTime();
        String result = "success";
        try {
            return task.run();
        } catch (Exception | Error failure) {
            result = outcome(failure, false);
            throw failure;
        } finally {
            recordDuration(metric, tags.and("outcome", result), start);
        }
    }

    public static void recordDuration(String metric, Tags tags, long startNanos) {
        composite.timer(metric, tags).record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    }

    public static <T> T measureService(String type, Supplier<T> request) {
        return measureService(type, "", 1, request, result -> 1);
    }

    public static <T> T measureSqlRecApi(Map<String, ? extends List<?>> inputs, Supplier<T> request,
                                         ToLongFunction<T> size) {
        long rows = inputs.values().stream().mapToLong(List::size).sum();
        return measureService("sqlrec", "", rows, request, size);
    }

    /** Targets are configured service names. Never use request URLs as labels. */
    public static <T> T measureService(String type, String target, long rows,
            Supplier<T> request, ToLongFunction<T> size) {
        Tags tags = Tags.of("type", type, "target", target == null ? "" : target);
        composite.summary(Consts.METRICS_SERVICE_REQUEST_ROWS, tags).record(rows);
        var active = startInFlight(Consts.METRICS_SERVICE_INFLIGHT, tags);
        try {
            T result = measure(Consts.METRICS_SERVICE_REQUEST_DURATION, tags, request::get);
            composite.summary(Consts.METRICS_SERVICE_RESPONSE_ROWS, tags).record(size.applyAsLong(result));
            return result;
        } finally {
            active.decrementAndGet();
        }
    }

    public static void recordServiceBytes(String type, String request, String response) {
        if (composite.getRegistries().isEmpty()) {
            return;
        }
        composite.summary(Consts.METRICS_SERVICE_REQUEST_BYTES, "type", type)
                .record(request.getBytes(StandardCharsets.UTF_8).length);
        composite.summary(Consts.METRICS_SERVICE_RESPONSE_BYTES, "type", type)
                .record(response.getBytes(StandardCharsets.UTF_8).length);
    }

    public static <T, E extends Exception> T measurePoolAcquire(String backend, Task<T, E> task) throws E {
        return measure(Consts.METRICS_POOL_ACQUIRE_DURATION, Tags.of("backend", backend), task);
    }

    public static void recordRetry(String backend) {
        composite.counter(Consts.METRICS_BACKEND_RETRIES, "backend", backend).increment();
    }

    public static void recordJdbcAffected(String table, int... counts) {
        if (counts == null) return;
        long rows = 0;
        for (int count : counts) {
            // SUCCESS_NO_INFO means the driver cannot tell how many rows changed.
            if (count < 0) return;
            rows += count;
        }
        composite.summary(Consts.METRICS_JDBC_AFFECTED_ROWS, "table", table).record(rows);
    }

    public static <T> T measurePrimaryKeyLoad(String table, Supplier<T> task) {
        return measure(Consts.METRICS_TABLE_GET_BY_PRIMARY_KEY_BACKEND_DURATION, Tags.of("table", table), task::get);
    }

    public static void recordPrimaryKeyResult(String table, Set<Object> keys, Map<Object, List<Object[]>> result) {
        if (composite.getRegistries().isEmpty()) return;
        long found = 0;
        long rows = 0;
        for (Object key : keys) {
            List<Object[]> matches = result.get(key);
            if (matches != null && !matches.isEmpty()) {
                found++;
                rows += matches.size();
            }
        }
        composite.summary(Consts.METRICS_TABLE_GET_BY_PRIMARY_KEY_FOUND_KEYS, "table", table).record(found);
        composite.summary(Consts.METRICS_TABLE_GET_BY_PRIMARY_KEY_ROWS, "table", table).record(rows);
    }

    public static void recordTableQuery(String table, String outcome, String durationMetric,
            String countMetric, long durationNanos, long count) {
        Tags tags = Tags.of("table", table, "outcome", outcome);
        composite.timer(durationMetric, tags).record(durationNanos, TimeUnit.NANOSECONDS);
        composite.summary(countMetric, tags).record(count);
    }

    public static boolean measureTableWrite(String table, String operation, boolean batch, int requested,
                                            IntSupplier size, BooleanSupplier write) {
        int before = size.getAsInt();
        long start = System.nanoTime();
        String status = "success";
        try {
            return write.getAsBoolean();
        } catch (Throwable failure) {
            status = outcome(failure, false);
            throw failure;
        } finally {
            recordTableWrite(table, operation, Boolean.toString(batch), status, System.nanoTime() - start,
                    requested, size.getAsInt() - before);
        }
    }

    private static void recordTableWrite(String table, String operation, String batch, String outcome,
                                        long durationNanos, int requested, int accepted) {
        Tags tags = Tags.of("table", table, "operation", operation, "batch", batch, "outcome", outcome);
        composite.timer(Consts.METRICS_TABLE_WRITE_DURATION, tags).record(durationNanos, TimeUnit.NANOSECONDS);
        composite.summary(Consts.METRICS_TABLE_WRITE_REQUESTED_ROWS, tags).record(requested);
        if ("success".equals(outcome)) {
            composite.summary(Consts.METRICS_TABLE_WRITE_ACCEPTED_ROWS, tags).record(accepted);
            if (accepted == 0) {
                composite.counter(Consts.METRICS_TABLE_WRITE_UNCHANGED, tags).increment();
            }
        }
    }

    public static double getNodeAvgExecTimeMs(String nodeName) {
        return getNodeAverage(nodeName, Consts.METRICS_NODE_EXEC_DURATION, Search::timers,
                Timer::count, timer -> timer.totalTime(TimeUnit.MILLISECONDS));
    }

    public static double getNodeAvgDataCount(String nodeName) {
        return getNodeAverage(nodeName, Consts.METRICS_NODE_ROWS, Search::summaries,
                DistributionSummary::count, DistributionSummary::totalAmount);
    }

    public static Map<String, Long> getNodeDynamicCallCounts(String nodeName) {
        try {
            Map<String, Long> counts = new HashMap<>();
            var counters = composite.find(Consts.METRICS_FUNCTION_DYNAMIC_CALLS).tag("name", nodeName).counters();
            for (var counter : counters) {
                String target = counter.getId().getTag("target");
                long count = (long) counter.count();
                if (target != null && !target.isBlank() && count > 0) {
                    counts.merge(target, count, Long::sum);
                }
            }
            return counts;
        } catch (Exception e) {
            log.debug("Failed to get dynamic call counts for node: {}", nodeName, e);
            return Map.of();
        }
    }

    private static <T> double getNodeAverage(String nodeName, String metricName,
            Function<Search, Collection<T>> findMeters, ToLongFunction<T> countOf, ToDoubleFunction<T> totalOf) {
        try {
            Tags tags = Tags.of("name", nodeName, "outcome", "success");
            Collection<T> meters = findMeters.apply(composite.find(metricName).tags(tags));
            long count = meters.stream().mapToLong(countOf).sum();
            double total = meters.stream().mapToDouble(totalOf).sum();
            return count > 0 ? total / count : -1;
        } catch (Exception e) {
            log.debug("Failed to get {} average for node: {}", metricName, nodeName);
            return -1;
        }
    }

    /** Bind the current table cache, replacing meters for any previous instance. */
    public static synchronized void registerTableCacheMetrics(String table, Cache<?, ?> cache) {
        // Re-registering the same meter IDs alone would keep observing the old cache.
        unregisterTableCacheMetrics(table);
        if (cache != null) {
            CaffeineCacheMetrics.monitor(composite, cache, table, "table", table);
        }
    }

    public static synchronized void unregisterTableCacheMetrics(String table) {
        composite.getMeters().stream()
                .filter(meter -> meter.getId().getName().startsWith("cache.")
                        && table.equals(meter.getId().getTag("cache"))
                        && table.equals(meter.getId().getTag("table")))
                .forEach(composite::remove);
    }

    /** Configure an exporting registry before adding it to the composite or registering meters. */
    public static void configureRegistry(MeterRegistry registry) {
        registry.config().meterFilter(new MeterFilter() {
            @Override
            public DistributionStatisticConfig configure(Meter.Id id, DistributionStatisticConfig config) {
                String name = id.getName();
                boolean histogram = name.equals(Consts.METRICS_HTTP_REQUEST_DURATION)
                        || name.equals(Consts.METRICS_API_EXECUTION_DURATION)
                        || name.equals(Consts.METRICS_SQL_EXECUTION_DURATION)
                        || name.equals(Consts.METRICS_TABLE_WRITE_DURATION)
                        || name.equals(Consts.METRICS_SERVICE_REQUEST_DURATION)
                        || name.equals(Consts.METRICS_HTTP_QUEUE_DURATION)
                        || name.equals(Consts.METRICS_THRIFT_EXECUTE_DURATION)
                        || name.equals(Consts.METRICS_TABLE_SCAN_DURATION)
                        || name.equals(Consts.METRICS_TABLE_GET_BY_PRIMARY_KEY_DURATION)
                        || name.equals(Consts.METRICS_TABLE_VECTOR_SEARCH_DURATION)
                        || name.equals(Consts.METRICS_TABLE_TEXT_SEARCH_DURATION)
                        || (name.equals(Consts.METRICS_NODE_EXEC_DURATION)
                            && HISTOGRAM_NODES.contains(id.getTag("name")));
                if (!histogram || id.getType() != Meter.Type.TIMER) {
                    return config;
                }
                // Fixed SLO buckets, not the much larger generated percentile histogram.
                double[] boundaries = {5, 10, 25, 50, 100, 250, 500, 1000, 3000, 10_000, 30_000, 60_000};
                for (int i = 0; i < boundaries.length; i++) {
                    boundaries[i] *= TimeUnit.MILLISECONDS.toNanos(1);
                }
                return DistributionStatisticConfig.builder()
                        .serviceLevelObjectives(boundaries).build().merge(config);
            }
        });
        registry.config().onMeterRegistrationFailed((id, reason) -> {
            composite.counter(Consts.METRICS_REGISTRATION_FAILURES).increment();
            if (registrationWarningLogged.compareAndSet(false, true)) {
                log.warn("Metric registration failed for {}: {}; further failures are counted", id.getName(), reason);
            }
        });
    }

    /** Snapshot business variables once per event; fixed system tags take precedence on conflicts. */
    public static Tags createTags(Map<String, String> variables, String... keyValues) {
        Tags tags = Tags.empty();
        for (String key : BUSINESS_KEYS) {
            String value = variables == null ? null : variables.get(key);
            tags = tags.and(key, value == null || value.isBlank() ? "" : value);
        }
        return tags.and(keyValues);
    }

    private static List<String> parseKeys(String configured) {
        List<String> keys = parseList(configured);
        for (String key : keys) {
            if (!key.matches("[a-zA-Z_][a-zA-Z0-9_]*")) {
                throw new IllegalArgumentException("Invalid business metric variable: " + key);
            }
        }
        return Collections.unmodifiableList(keys);
    }

    private static List<String> parseList(String configured) {
        Set<String> values = new LinkedHashSet<>();
        for (String value : configured.split(",")) {
            String trimmed = value.trim();
            if (!trimmed.isEmpty()) {
                values.add(trimmed);
            }
        }
        return new ArrayList<>(values);
    }

    /** Classify wrapped failures without assigning arbitrary exception names to labels. */
    public static String outcome(Throwable failure, boolean cancelled) {
        Throwable cause = failure;
        for (int depth = 0; cause != null && depth < 32; depth++, cause = cause.getCause()) {
            if (cause instanceof java.util.concurrent.TimeoutException
                    || cause instanceof java.sql.SQLTimeoutException
                    || cause instanceof java.net.SocketTimeoutException
                    || cause instanceof java.net.http.HttpTimeoutException) {
                return "timeout";
            }
            if (cause instanceof java.util.concurrent.CancellationException || cause instanceof InterruptedException) {
                cancelled = true;
            }
            if (cause instanceof Error) {
                return "error";
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return cancelled ? "cancelled" : "error";
    }
}
