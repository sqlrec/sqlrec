package com.sqlrec.frontend.thrift;

import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.executor.SqlProcessResult;
import com.sqlrec.frontend.utils.ThriftUtils;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hive.service.rpc.thrift.TFetchOrientation;
import org.apache.hive.service.rpc.thrift.TOperationState;
import org.apache.hive.service.rpc.thrift.TRowSet;

import java.util.ArrayList;
import java.util.List;

/** Local execution result and its fetch cursor. */
public class SqlOperation implements AutoCloseable {
    private final SqlProcessResult coreResult;
    private final String queryId;
    private final boolean metadataOperation;
    private String msg;
    private Exception exception;
    private boolean closed;
    private boolean sqlCursorOpened;
    private Enumerator<Object[]> sqlCursor;
    private final List<Object[]> pendingSqlRows = new ArrayList<>();
    private List<Object[]> resultRows;
    private long fetchOffset;

    public record ResultPage(TRowSet rows, boolean hasMoreRows) {}

    public SqlOperation(SqlProcessResult result, String queryId) {
        this(result, queryId, false);
    }

    private SqlOperation(SqlProcessResult result, String queryId, boolean metadataOperation) {
        this.coreResult = result;
        this.queryId = queryId;
        this.metadataOperation = metadataOperation;
    }

    public static SqlOperation metadata(SqlProcessResult result, String queryId) {
        return new SqlOperation(result, queryId, true);
    }

    /** SQL rows are read once in order. JDBC metadata also supports rewinding. */
    public synchronized ResultPage fetch(TFetchOrientation orientation, long maxRows) throws Exception {
        if (exception != null) {
            throw exception;
        }
        if (closed) {
            throw new IllegalStateException("Operation is closed");
        }
        if (metadataOperation) {
            return fetchMetadataPage(orientation, maxRows);
        }
        if (orientation != TFetchOrientation.FETCH_NEXT) {
            throw new UnsupportedOperationException("Only FETCH_NEXT is supported for local SQL results");
        }
        if (!checkCompletion()) {
            throw new IllegalStateException("Operation is still running. Check operation status before fetching results.");
        }
        return fetchSqlPage(maxRows > 0 ? maxRows : Long.MAX_VALUE);
    }

    private ResultPage fetchSqlPage(long maxRows) {
        readSqlRows(maxRows);
        int count = (int) Math.min(maxRows, pendingSqlRows.size());
        List<Object[]> pageRows = pendingSqlRows.subList(0, count);
        ResultPage page = resultPage(Linq4j.asEnumerable(pageRows), fetchOffset, pendingSqlRows.size() > count);
        pageRows.clear();
        fetchOffset += count;
        return page;
    }

    private void readSqlRows(long maxRows) {
        try {
            if (!sqlCursorOpened) {
                Enumerable<Object[]> rows = coreResult.getFields() == null
                        ? RowTransformUtils.getMsgEnumerable("no output") : coreResult.getEnumerable();
                sqlCursorOpened = true;
                coreResult.setEnumerable(null);
                sqlCursor = rows == null ? null : rows.enumerator();
            }
            // Look ahead one row for hasMoreRows. Keep the page until conversion succeeds.
            while (sqlCursor != null && pendingSqlRows.size() <= maxRows) {
                if (!sqlCursor.moveNext()) {
                    closeSqlCursor();
                    break;
                }
                pendingSqlRows.add(sqlCursor.current().clone());
            }
        } catch (RuntimeException failure) {
            pendingSqlRows.clear();
            try {
                closeSqlCursor();
            } catch (RuntimeException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            fail(failure);
            throw failure;
        }
    }

    private void closeSqlCursor() {
        if (sqlCursor != null) {
            Enumerator<Object[]> cursor = sqlCursor;
            sqlCursor = null;
            cursor.close();
        }
    }

    private ResultPage fetchMetadataPage(TFetchOrientation orientation, long maxRows) {
        if (orientation != TFetchOrientation.FETCH_NEXT && orientation != TFetchOrientation.FETCH_FIRST) {
            throw new UnsupportedOperationException("Only FETCH_NEXT and FETCH_FIRST are supported locally");
        }
        if (maxRows <= 0) {
            throw new IllegalArgumentException("maxRows must be positive");
        }
        if (resultRows == null) {
            Enumerable<Object[]> rows = coreResult.getEnumerable();
            resultRows = rows == null ? List.of() : rows.toList();
        }
        int start = orientation == TFetchOrientation.FETCH_FIRST ? 0 : (int) fetchOffset;
        int end = start + (int) Math.min(maxRows, resultRows.size() - start);
        ResultPage page = resultPage(Linq4j.asEnumerable(resultRows.subList(start, end)), start,
                end < resultRows.size());
        fetchOffset = end;
        return page;
    }

    private ResultPage resultPage(Enumerable<Object[]> values, long offset, boolean hasMoreRows) {
        TRowSet rows = ThriftUtils.convertObjectArrayToTRowSet(values, getFields());
        rows.setStartRowOffset(offset);
        return new ResultPage(rows, hasMoreRows);
    }

    public List<RelDataTypeField> getFields() {
        return coreResult.getFields() == null ? DataTypeUtils.getStringTypeField("sys_warn") : coreResult.getFields();
    }

    public synchronized TOperationState getState() {
        if (exception != null) {
            return TOperationState.ERROR_STATE;
        }
        try {
            return checkCompletion() ? TOperationState.FINISHED_STATE : TOperationState.RUNNING_STATE;
        } catch (Exception failure) {
            return TOperationState.ERROR_STATE;
        }
    }

    private boolean checkCompletion() throws Exception {
        try {
            return coreResult.isCompleted();
        } catch (Exception failure) {
            fail(failure);
            throw failure;
        }
    }

    public String getQueryId() {
        return queryId;
    }

    public synchronized String getMsg() {
        return msg;
    }

    public synchronized void fail(Exception failure) {
        exception = failure;
        msg = "exec error: " + ExceptionUtils.getStackTrace(failure);
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        pendingSqlRows.clear();
        resultRows = null;
        coreResult.setEnumerable(null);
        try {
            closeSqlCursor();
        } finally {
            coreResult.close();
        }
    }
}
