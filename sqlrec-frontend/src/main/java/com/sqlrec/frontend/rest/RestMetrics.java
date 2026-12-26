package com.sqlrec.frontend.rest;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.common.internal.utils.SqlStatementUtils;
import com.sqlrec.common.rest.ExecuteData;
import com.sqlrec.common.runtime.ExecuteContext;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.netty.channel.ChannelFutureListener;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;

import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;

import static com.sqlrec.frontend.rest.HttpServerHandler.*;

final class RestMetrics {
    private static final MeterRegistry registry = MetricsUtils.getCompositeMeterRegistry();

    private RestMetrics() {
    }

    static <T> T prepare(String stage, MetricsUtils.Task<T, Exception> task) throws Exception {
        // Keep unresolved API names out of the registry.
        return prepare(stage, "unknown", null, task);
    }

    static <T> T prepare(String stage, String api, Map<String, String> params,
                         MetricsUtils.Task<T, Exception> task) throws Exception {
        try {
            return MetricsUtils.measure(Consts.METRICS_API_PREPARE_DURATION, Tags.of("stage", stage), task);
        } catch (Exception | Error failure) {
            recordCompletion(MetricsUtils.createTags(params, "api", api), MetricsUtils.outcome(failure, false));
            throw failure;
        }
    }

    static void recordInput(Map<String, String> params, String api, String table, int rows) {
        Tags tags = MetricsUtils.createTags(params, "api", api, "table", table);
        registry.summary(Consts.METRICS_API_INPUT_ROWS, tags).record(rows);
    }

    static ExecuteData measureApi(String api, ExecuteContext context, Supplier<ExecuteData> task) {
        var active = MetricsUtils.startInFlight(Consts.METRICS_API_INFLIGHT, Tags.of("api", api));
        long start = System.nanoTime();
        String outcome = "success";
        ExecuteData result = null;
        try {
            result = task.get();
            return result;
        } catch (RuntimeException | Error failure) {
            outcome = MetricsUtils.outcome(failure, context.isCancelled());
            throw failure;
        } finally {
            active.decrementAndGet();
            Tags tags = MetricsUtils.createTags(context.getVariables(), "api", api);
            MetricsUtils.recordDuration(Consts.METRICS_API_EXECUTION_DURATION, tags.and("outcome", outcome), start);
            if (result != null) recordResult(tags, result);
            recordCompletion(tags, outcome);
        }
    }

    private static void recordCompletion(Tags tags, String outcome) {
        registry.counter(Consts.METRICS_API_COMPLETION, tags.and("outcome", outcome)).increment();
    }

    private static void recordResult(Tags tags, ExecuteData result) {
        var data = result.getData();
        String kind = data == null ? "no_result" : data.isEmpty() ? "empty" : "non_empty";
        registry.counter(Consts.METRICS_API_RESULT, tags.and("result", kind)).increment();
        if (data != null) {
            registry.summary(Consts.METRICS_API_OUTPUT_ROWS, tags).record(data.size());
        }
    }

    static ExecuteData measureSql(ExecuteContext context, String sql, MetricsUtils.Task<ExecuteData, Exception> task)
            throws Exception {
        long start = System.nanoTime();
        String outcome = "success";
        try {
            ExecuteData result = task.run();
            if (result.getMsg() != null) outcome = "error";
            return result;
        } catch (Exception | Error failure) {
            outcome = MetricsUtils.outcome(failure, context.isCancelled());
            throw failure;
        } finally {
            String type = SqlStatementUtils.firstWord(sql).toUpperCase(Locale.ROOT);
            Tags tags = MetricsUtils.createTags(context.getVariables(), "statement_type", type, "outcome", outcome);
            MetricsUtils.recordDuration(Consts.METRICS_SQL_EXECUTION_DURATION, tags, start);
        }
    }

    // Timestamp each pipelined request separately, without trusting client headers.
    static final class QueuedRequest extends DefaultFullHttpRequest {
        final long enqueued = System.nanoTime();

        QueuedRequest(FullHttpRequest request) {
            super(request.protocolVersion(), request.method(), request.uri(), request.content(),
                    request.headers(), request.trailingHeaders());
            setDecoderResult(request.decoderResult());
        }
    }

    static void recordRejected() {
        registry.counter(Consts.METRICS_HTTP_REJECTED).increment();
    }

    static FullHttpResponse measureHttp(FullHttpRequest request, Supplier<FullHttpResponse> task) {
        if (request instanceof QueuedRequest queued) {
            MetricsUtils.recordDuration(Consts.METRICS_HTTP_QUEUE_DURATION, Tags.empty(), queued.enqueued);
        }
        var active = MetricsUtils.startInFlight(Consts.METRICS_HTTP_INFLIGHT, Tags.empty());
        try {
            return task.get();
        } finally {
            active.decrementAndGet();
        }
    }

    static FullHttpResponse measureSerialization(String route, Supplier<FullHttpResponse> task) {
        return MetricsUtils.measure(Consts.METRICS_HTTP_SERIALIZE_DURATION, Tags.of("route", route), task::get);
    }

    static ChannelFutureListener responseListener(FullHttpRequest request, FullHttpResponse response,
                                                   String path, long startNanos) {
        Tags tags = Tags.of("path", metricsPath(path))
                .and("method", request.method().name())
                .and("status", String.valueOf(response.status().code()));

        if (path.startsWith(API_V1_PREFIX) || SQL_V1_PATH.equals(path)) {
            String route = SQL_V1_PATH.equals(path) ? "sql" : "api";
            registry.summary(Consts.METRICS_HTTP_REQUEST_BYTES, "route", route).record(request.content().readableBytes());
            registry.summary(Consts.METRICS_HTTP_RESPONSE_BYTES, "route", route).record(response.content().readableBytes());
        }
        return future -> {
            MetricsUtils.recordDuration(Consts.METRICS_HTTP_REQUEST_DURATION, tags, startNanos);
            if (!future.isSuccess()) {
                registry.counter(Consts.METRICS_HTTP_RESPONSE_WRITE_FAILURES, tags).increment();
            }
        };
    }

    private static String metricsPath(String path) {
        if (SQL_V1_PATH.equals(path) || METRICS_PATH.equals(path) || HEALTH_PATH.equals(path)) {
            return path;
        }
        if (path.startsWith(API_V1_PREFIX)) {
            // Accepted tradeoff (2026-11-06): keep full API paths as metric labels,
            // including unauthenticated requests. Distinct paths can grow the meter
            // registry without bound. Intentionally deferred by the project owner;
            // do not report this known issue again unless asked to revisit it.
            return path;
        }
        if (path.startsWith(UI_STATIC_PREFIX)) {
            return UI_STATIC_PREFIX + "*";
        }
        if (path.startsWith(UI_API_PREFIX)) {
            return UI_API_PREFIX + "*";
        }
        return "unmatched";
    }
}
