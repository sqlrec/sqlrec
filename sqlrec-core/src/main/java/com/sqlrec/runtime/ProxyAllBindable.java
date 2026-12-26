package com.sqlrec.runtime;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.utils.ExecutorServiceUtils;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.TableTextFormatter;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.utils.SchemaUtils;
import com.sqlrec.utils.TraceUtils;
import io.micrometer.core.instrument.Tags;
import io.opentelemetry.api.trace.Span;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class ProxyAllBindable extends ForwardingBindable {
    private static final Logger log = LoggerFactory.getLogger(ProxyAllBindable.class);

    private final BindableInterface delegate;

    public ProxyAllBindable(BindableInterface delegate) {
        this.delegate = delegate;
    }

    public static BindableInterface wrap(BindableInterface bindable) {
        if (bindable instanceof ProxyAllBindable) {
            return bindable;
        }
        return new ProxyAllBindable(bindable);
    }

    @Override
    protected BindableInterface metadataDelegate() {
        return delegate;
    }

    // IF checks only its selected clause. Merges can consume failed inputs as empty tables.
    static boolean shouldSkip(ExecuteContextImpl context, BindableInterface statement, boolean allowRecovery) {
        if (!allowRecovery || !(statement instanceof CacheTableBindable) || statement.isUnionSql()) {
            return false;
        }
        for (String name : statement.getReadTables()) {
            CacheTable table = SchemaUtils.tryGetCacheTable(name, context.getSchema());
            if (table != null && !table.isReady()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Enumerable<Object[]> bind(ExecuteContextImpl context) {
        if (context.isCancelled()) {
            recordCancelled(context, "before_start");
            throw new RuntimeException("node " + getName() + " execution cancelled before start");
        }

        long startTime = System.nanoTime();
        long count = 0;
        String status = "success";
        boolean debugPrint = isDebugPrintEnabled(context);
        String logId = context.getLogId();
        String nodeName = getName();

        ExecuteContextImpl traceContext = context.child();
        Span span = TraceUtils.startSpan(traceContext, nodeName);

        if (debugPrint) {
            log.info("[{}] node [{}] start execution", logId, nodeName);
        }

        Throwable error = null;
        try {
            Enumerable<Object[]> result;
            if (shouldSkip(context, delegate, delegate.isIgnoreException())) {
                status = "skipped";
                result = CacheTableBindable.publishFailure(context, delegate);
            } else {
                result = executeWithRecovery(context, traceContext);
            }
            if (context.isCancelled()) {
                throw new RuntimeException("node " + nodeName + " execution cancelled");
            }
            count = printAndCountResult(context, debugPrint, result);

            if (debugPrint) {
                log.info("[{}] node [{}] execution complete, cost {} ms", logId, nodeName,
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime));
            }
            return result;
        } catch (Throwable failure) {
            error = failure;
            if (failure instanceof Error) {
                status = "error";
                throw (Error) failure;
            }
            if (context.isCancelled()) {
                status = "cancelled";
                throw propagate(failure);
            }
            boolean timeout = failure instanceof TimeoutException;
            status = timeout ? "timeout" : "error";
            String message = timeout
                    ? "Node " + nodeName + " execution timeout"
                    : "Node " + nodeName + " execution failed";
            throw new RuntimeException(message, failure);
        } finally {
            long duration = System.nanoTime() - startTime;
            TraceUtils.endSpan(span, logId, TimeUnit.NANOSECONDS.toMillis(duration), count, status, error);
            Tags tags = MetricsUtils.createTags(context.getVariables(), "name", getName());
            MetricsUtils.getCompositeMeterRegistry()
                    .timer(Consts.METRICS_NODE_EXEC_DURATION, tags.and("outcome", status))
                    .record(duration, TimeUnit.NANOSECONDS);
            if ("success".equals(status)) {
                MetricsUtils.getCompositeMeterRegistry()
                        .summary(Consts.METRICS_NODE_ROWS, tags.and("outcome", status))
                        .record(count);
            } else if ("cancelled".equals(status)) {
                MetricsUtils.getCompositeMeterRegistry()
                        .counter(Consts.METRICS_NODE_CANCELLED, tags.and("phase", "running")).increment();
            }
        }
    }

    private Enumerable<Object[]> executeWithRecovery(
            ExecuteContextImpl context,
            ExecuteContextImpl nodeContext
    ) throws Throwable {
        try {
            return executeDelegate(nodeContext);
        } catch (Throwable failure) {
            nodeContext.cancel();
            Throwable cause = ExecutorServiceUtils.unwrap(failure);
            Enumerable<Object[]> recovered = recoverIgnoredCacheFailure(context, cause);
            if (recovered != null) {
                return recovered;
            }
            throw cause;
        }
    }

    private Enumerable<Object[]> executeDelegate(ExecuteContextImpl nodeContext)
            throws Throwable {
        long timeout = SqlRecConfigs.NODE_EXEC_TIMEOUT
                .getValueWithEnvFallback(nodeContext.getVariables());
        if (timeout <= 0 || !delegate.isTimeoutAble(nodeContext)) {
            return delegate.bind(nodeContext);
        }

        return ExecutorServiceUtils.execute(() -> delegate.bind(nodeContext), nodeContext, timeout);
    }

    private RuntimeException propagate(Throwable failure) {
        if (failure instanceof RuntimeException) {
            return (RuntimeException) failure;
        }
        return new RuntimeException(failure.getMessage(), failure);
    }

    private Enumerable<Object[]> recoverIgnoredCacheFailure(
            ExecuteContextImpl context,
            Throwable failure
    ) {
        if (!SqlRecConfigs.IGNORE_UNION_EXCEPTION
                .getValueWithEnvFallback(context.getVariables())
                || !delegate.isIgnoreException()
                || context.isCancelled()) {
            return null;
        }

        String cacheTableName = delegate.getCacheTableName();
        if (StringUtils.isEmpty(cacheTableName) || delegate.getCacheTableDataFields() == null) {
            return null;
        }

        // Recovery handles this node's interruption; later nodes may block normally.
        Thread.interrupted();
        log.warn("ignore exception when bind cache table {}: {}", cacheTableName, failure.getMessage(), failure);
        Tags tags = MetricsUtils.createTags(context.getVariables(), "name", getName());
        MetricsUtils.getCompositeMeterRegistry()
                .counter(Consts.METRICS_CACHE_TABLE_IGNORE_EXCEPTION, tags)
                .increment();

        return CacheTableBindable.publishFailure(context, delegate);
    }

    private void recordCancelled(ExecuteContext context, String phase) {
        Tags tags = MetricsUtils.createTags(context.getVariables(), "name", getName(), "phase", phase);
        MetricsUtils.getCompositeMeterRegistry()
                .counter(Consts.METRICS_NODE_CANCELLED, tags)
                .increment();
    }

    private boolean isDebugPrintEnabled(ExecuteContext context) {
        return SqlRecConfigs.DEBUG_PRINT
                .getValueWithEnvFallback(context.getVariables());
    }

    private void printNodeResult(ExecuteContext context, String nodeName,
                                 Enumerable<Object[]> data, List<RelDataTypeField> fields) {
        String logId = context.getLogId();
        log.info("[{}] node [{}] output:", logId, nodeName);
        List<String> tableLines = TableTextFormatter.formatAsTable(data, fields);
        for (String line : tableLines) {
            log.info("[{}] {}", logId, line);
        }
    }

    private long printAndCountResult(ExecuteContextImpl context,
                                     boolean debugPrint, Enumerable<Object[]> result) {
        String logId = context.getLogId();
        String nodeName = getName();

        if (result == null) {
            if (debugPrint) {
                log.info("[{}] node [{}] return data is null", logId, nodeName);
            }
            return 0;
        }

        // CACHE returns a one-row receipt. Report the rows it published instead.
        String tableName = delegate.getCacheTableName();
        CacheTable table = null;
        if (StringUtils.isNotEmpty(tableName)) {
            table = SchemaUtils.tryGetCacheTable(tableName, context.getSchema());
            if (table == null) {
                return 0;
            }
        }

        var rows = table == null ? result : table.scan(null);
        long count = rows.count();
        if (debugPrint) {
            var fields = table == null ? delegate.getReturnDataFields() : table.getDataFields();
            printNodeResult(context, nodeName, rows, fields);
        }
        return count;
    }

    @Override
    public List<RelDataTypeField> getReturnDataFields() {
        return delegate.getReturnDataFields();
    }

    @Override
    public boolean containsReturn() {
        return delegate.containsReturn();
    }

    @Override
    public void setIgnoreException(boolean ignoreException) {
        delegate.setIgnoreException(ignoreException);
    }

    @Override
    public boolean isIgnoreException() {
        return delegate.isIgnoreException();
    }

    @Override
    public String getCacheTableName() {
        return delegate.getCacheTableName();
    }

    @Override
    public List<RelDataTypeField> getCacheTableDataFields() {
        return delegate.getCacheTableDataFields();
    }

    public BindableInterface getDelegate() {
        return delegate;
    }

    @Override
    public String getName() {
        return delegate.getName();
    }

    @Override
    public void setName(String name) {
        delegate.setName(name);
    }

    @Override
    public String getSql() {
        return delegate.getSql();
    }

    @Override
    public void setSql(String sql) {
        delegate.setSql(sql);
    }
}
