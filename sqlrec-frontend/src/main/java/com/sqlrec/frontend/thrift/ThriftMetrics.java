package com.sqlrec.frontend.thrift;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.frontend.utils.ThriftUtils;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import org.apache.hive.service.rpc.thrift.*;
import org.apache.thrift.TException;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/** One terminal observation per handle, even with concurrent status polls and close. */
final class ThriftMetrics {
    private static final MeterRegistry registry = MetricsUtils.getCompositeMeterRegistry();
    private final AtomicBoolean finished = new AtomicBoolean();
    private final String route;

    ThriftMetrics(String route) {
        this.route = route;
    }

    static void registerGauges(Map<?, ?> sessions, Map<?, ?> operations) {
        registry.gauge(Consts.METRICS_SESSION_ACTIVE_COUNT, sessions, Map::size);
        registry.gauge(Consts.METRICS_OPERATION_ACTIVE_COUNT, operations, Map::size);
    }

    static void sessionExpired() {
        registry.counter(Consts.METRICS_SESSION_EXPIRED).increment();
    }

    static void sessionOpened() {
        registry.counter(Consts.METRICS_SESSION_OPEN_COUNT).increment();
    }

    static void sessionClosed() {
        registry.counter(Consts.METRICS_SESSION_CLOSE_COUNT).increment();
    }

    static void operationOpened() {
        registry.counter(Consts.METRICS_OPERATION_OPEN_COUNT).increment();
    }

    void operationClosed() {
        finish("closed");
        registry.counter(Consts.METRICS_OPERATION_CLOSE_COUNT).increment();
    }

    void cancelRequested() {
        registry.counter(Consts.METRICS_THRIFT_CANCEL, "route", route).increment();
        if ("local".equals(route)) finish("cancelled");
    }

    static void recordLocalExecution(long start, Throwable failure) {
        String outcome = failure == null ? "success" : MetricsUtils.outcome(failure, false);
        MetricsUtils.recordDuration(Consts.METRICS_THRIFT_EXECUTE_DURATION,
                Tags.of("route", "local", "outcome", outcome), start);
    }

    static TExecuteStatementResp measureGateway(long start, MetricsUtils.Task<TExecuteStatementResp, TException> task)
            throws TException {
        return measure(Consts.METRICS_THRIFT_EXECUTE_DURATION, "gateway", start, task, TExecuteStatementResp::getStatus);
    }

    TFetchResultsResp measureFetch(TFetchResultsReq request, MetricsUtils.Task<TFetchResultsResp, TException> task)
            throws TException {
        var response = measure(Consts.METRICS_THRIFT_FETCH_DURATION, route, System.nanoTime(), task,
                TFetchResultsResp::getStatus);
        if (request.getFetchType() == 0 && ThriftUtils.isSuccess(response.getStatus())) {
            fetched(response.getResults());
            if ("local".equals(route)) finish("success");
        }
        return response;
    }

    // A Thrift call may return normally with an error status.
    private static <T> T measure(String metric, String route, long start, MetricsUtils.Task<T, TException> task,
                                 Function<T, TStatus> status) throws TException {
        String outcome = "error";
        try {
            T response = task.run();
            if (ThriftUtils.isSuccess(status.apply(response))) outcome = "success";
            return response;
        } catch (TException | RuntimeException failure) {
            outcome = MetricsUtils.outcome(failure, false);
            throw failure;
        } finally {
            MetricsUtils.recordDuration(metric, Tags.of("route", route, "outcome", outcome), start);
        }
    }

    void observe(TGetOperationStatusResp response) {
        if (!ThriftUtils.isSuccess(response.getStatus())) return;
        TOperationState state = response.getOperationState();
        if (state == null) return;
        switch (state) {
            case FINISHED_STATE -> finish("success");
            case ERROR_STATE -> finish("error");
            case CANCELED_STATE -> finish("cancelled");
            case TIMEDOUT_STATE -> finish("timeout");
            case CLOSED_STATE -> finish("closed");
            default -> { } // No terminal state observed yet.
        }
    }

    private void finish(String outcome) {
        if (finished.compareAndSet(false, true)) {
            registry.counter(Consts.METRICS_THRIFT_OPERATION_COMPLETED,
                    "route", route, "outcome", outcome).increment();
        }
    }

    private void fetched(TRowSet rows) {
        // Binary column blocks cannot be counted without decoding. Never read the cursor again.
        if (rows == null || rows.isSetBinaryColumns()) return;
        int size = rows.getColumnsSize() == 0 ? rows.getRowsSize()
                : switch (rows.getColumns().getFirst().getFieldValue()) {
                    case TBoolColumn column -> column.getValuesSize();
                    case TByteColumn column -> column.getValuesSize();
                    case TI16Column column -> column.getValuesSize();
                    case TI32Column column -> column.getValuesSize();
                    case TI64Column column -> column.getValuesSize();
                    case TDoubleColumn column -> column.getValuesSize();
                    case TStringColumn column -> column.getValuesSize();
                    case TBinaryColumn column -> column.getValuesSize();
                    case null, default -> -1;
                };
        if (size >= 0) {
            registry.summary(Consts.METRICS_THRIFT_FETCH_ROWS, "route", route).record(size);
        }
    }
}
