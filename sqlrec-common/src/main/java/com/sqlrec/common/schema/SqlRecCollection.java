package com.sqlrec.common.schema;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.utils.MetricsUtils;
import io.micrometer.core.instrument.Tags;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;

public abstract class SqlRecCollection implements Collection<Object[]> {
    private static final Logger log = LoggerFactory.getLogger(SqlRecCollection.class);

    /**
     * Number of rows accepted by the current modification operation.
     *
     * <p>This is deliberately not the remote table cardinality. A remote table may not
     * support an efficient or consistent count query, while Calcite only uses the value
     * before and after a TableModify operation to calculate the affected-row count.</p>
     */
    protected int size = 0;
    protected final String tableName;

    public SqlRecCollection(String tableName) {
        this.tableName = tableName;
    }

    public abstract SqlRecTable getSqlRecTable();

    protected abstract boolean addImpl(Object[] objects);

    protected abstract boolean removeImpl(Object[] objects);

    protected int replaceAllImpl(List<Object[]> oldRows, List<Object[]> newRows, List<Integer> updateIndexes) {
        return addAllImpl(newRows) ? newRows.size() : 0;
    }

    /**
     * Applies a SQL UPDATE. The row arrays use table column order, and updateIndexes
     * identifies the columns assigned by SET, in statement order.
     */
    public boolean replaceAll(List<Object[]> oldRows, List<Object[]> newRows, List<Integer> updateIndexes) {
        if (oldRows.size() != newRows.size()) {
            throw new IllegalArgumentException("UPDATE row counts do not match");
        }
        long startTime = System.nanoTime();
        String status = "success";
        try {
            int updated = replaceAllImpl(oldRows, newRows, updateIndexes);
            size += updated;
            invalidateUpdateCache(oldRows, newRows);
            return updated > 0;
        } catch (Throwable e) {
            log.error("replaceAll in table {} error", tableName, e);
            status = MetricsUtils.outcome(e, false);
            throw e;
        } finally {
            recordDuration("update", "true", status, startTime);
        }
    }

    /** Invalidates the cache entries for the old and new rows of an UPDATE. */
    protected final void invalidateUpdateCache(List<Object[]> oldRows, List<Object[]> newRows) {
        oldRows.forEach(this::invalidateCacheIfNeeded);
        newRows.forEach(this::invalidateCacheIfNeeded);
    }

    protected boolean addAllImpl(Collection<? extends Object[]> c) {
        boolean modified = false;
        for (Object[] objects : c) {
            modified |= addImpl(objects);
        }
        return modified;
    }

    /** Converts Collection.removeAll arguments to a batch before any rows are deleted. */
    protected static List<Object[]> copyRows(Collection<?> values) {
        List<Object[]> rows = new ArrayList<>(values.size());
        for (Object value : values) {
            rows.add((Object[]) value);
        }
        return rows;
    }

    protected boolean removeAllImpl(Collection<?> c) {
        boolean modified = false;
        for (Object o : c) {
            modified |= removeImpl((Object[]) o);
        }
        return modified;
    }

    private void recordDuration(String operation, String batch, String status, long startTime) {
        Tags tags = Tags.of("table", tableName, "operation", operation, "batch", batch, "outcome", status);
        MetricsUtils.getCompositeMeterRegistry()
                .timer(Consts.METRICS_TABLE_WRITE_DURATION, tags)
                .record(System.nanoTime() - startTime, TimeUnit.NANOSECONDS);
    }

    private void invalidateCacheIfNeeded(Object[] row) {
        SqlRecTable table = getSqlRecTable();
        if (table instanceof SqlRecKvTable) {
            ((SqlRecKvTable) table).invalidateCache(row);
        }
    }

    @Override
    public int size() {
        return size;
    }

    @Override
    public boolean isEmpty() {
        // This is a Calcite TableModify compatibility adapter, not a view of
        // remote table cardinality. The value is intentionally fixed because
        // the remote store may not expose a reliable empty-state query.
        return false;
    }

    @Override
    public boolean contains(Object o) {
        throw new UnsupportedOperationException();
    }

    @Override
    public Iterator<Object[]> iterator() {
        throw new UnsupportedOperationException();
    }

    @Override
    public Object[] toArray() {
        throw new UnsupportedOperationException();
    }

    @Override
    public <T> T[] toArray(T[] a) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean add(Object[] objects) {
        long startTime = System.nanoTime();
        String status = "success";

        try {
            boolean result = addImpl(objects);
            if (result) {
                size += 1;
            }
            invalidateCacheIfNeeded(objects);
            return result;
        } catch (Throwable e) {
            log.error("add to table {} error", tableName, e);
            status = MetricsUtils.outcome(e, false);
            throw e;
        } finally {
            recordDuration("insert", "false", status, startTime);
        }
    }

    @Override
    public boolean remove(Object o) {
        if (!(o instanceof Object[])) {
            throw new RuntimeException("SqlRecCollection only support Object[]");
        }

        long startTime = System.nanoTime();
        String status = "success";

        try {
            boolean result = removeImpl((Object[]) o);
            // Keep the counter monotonic. Calcite compares the collection size before and
            // after TableModify; decrementing from the operation-local zero baseline would
            // produce a negative intermediate value for remote deletes.
            if (result) {
                size += 1;
            }
            invalidateCacheIfNeeded((Object[]) o);
            return result;
        } catch (Throwable e) {
            log.error("remove from table {} error", tableName, e);
            status = MetricsUtils.outcome(e, false);
            throw e;
        } finally {
            recordDuration("delete", "false", status, startTime);
        }
    }

    @Override
    public boolean containsAll(Collection<?> c) {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean addAll(Collection<? extends Object[]> c) {
        long startTime = System.nanoTime();
        String status = "success";

        try {
            boolean result = addAllImpl(c);
            if (result) {
                // A successful batch is counted as accepted rows. Individual remote
                // affected-row counts are not required by this compatibility layer.
                size += c.size();
            }
            for (Object[] row : c) {
                invalidateCacheIfNeeded(row);
            }
            return result;
        } catch (Throwable e) {
            log.error("addAll to table {} error", tableName, e);
            status = MetricsUtils.outcome(e, false);
            throw e;
        } finally {
            recordDuration("insert", "true", status, startTime);
        }
    }

    @Override
    public boolean removeAll(Collection<?> c) {
        for (Object o : c) {
            if (!(o instanceof Object[])) {
                throw new RuntimeException("SqlRecCollection only support Object[]");
            }
        }

        long startTime = System.nanoTime();
        String status = "success";

        try {
            boolean result = removeAllImpl(c);
            if (result) {
                // A successful batch is counted as accepted rows. The counter remains
                // operation-local and monotonic because remote table cardinality is unknown.
                size += c.size();
            }
            for (Object o : c) {
                invalidateCacheIfNeeded((Object[]) o);
            }
            return result;
        } catch (Throwable e) {
            log.error("removeAll from table {} error", tableName, e);
            status = MetricsUtils.outcome(e, false);
            throw e;
        } finally {
            recordDuration("delete", "true", status, startTime);
        }
    }

    @Override
    public boolean retainAll(Collection<?> c) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException();
    }
}
