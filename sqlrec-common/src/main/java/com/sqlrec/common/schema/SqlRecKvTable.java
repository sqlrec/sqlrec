package com.sqlrec.common.schema;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.utils.FilterUtils;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.common.utils.RowTransformUtils;
import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.QueryProvider;
import org.apache.calcite.linq4j.Queryable;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.prepare.Prepare;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.FilterableTable;
import org.apache.calcite.schema.ModifiableTable;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.Schemas;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Type;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

public abstract class SqlRecKvTable extends SqlRecTable implements ModifiableTable, FilterableTable {
    private static final Logger log = LoggerFactory.getLogger(SqlRecKvTable.class);

    private transient KvTableCache cache;
    private transient volatile List<RelDataTypeField> runtimeFields;

    @Override
    public void setTableName(String name) {
        super.setTableName(name);
        registerCacheMetrics();
    }

    private void registerCacheMetrics() {
        if (getTableName().isEmpty()) {
            return;
        }
        if (cache == null) {
            MetricsUtils.unregisterTableCacheMetrics(getTableName());
        } else {
            cache.registerMetrics(getTableName());
        }
    }

    /** Apply every supplied filter or throw UnsupportedOperationException before querying the store. */
    protected abstract Enumerable<Object[]> scanImpl(List<RexNode> filters);

    @Override
    public Enumerable<Object[]> scan(DataContext root, List<RexNode> filters) {
        long startTime = System.nanoTime();
        long count = 0;
        String status = "success";

        try {
            Enumerable<Object[]> result;
            List<RexNode> candidateFilters = filters;
            if (onlyFilterByPrimaryKey() && filters != null) {
                // The scan node receives the complete predicate, but primary-key-only
                // stores must use only a safe PK equality to obtain candidate rows.
                // The planner's outer LogicalCalc evaluates the complete predicate.
                candidateFilters = FilterUtils.getPrimaryKeyFilters(filters, getPrimaryKeyIndex());
            }
            Object primaryKeyValue =
                    FilterUtils.extractPrimaryKeyValue(candidateFilters, getPrimaryKeyIndex());
            if (primaryKeyValue != null) {
                SqlTypeName primaryKeyType = getPrimaryKeyType();
                primaryKeyValue = RowTransformUtils.convertScalar(primaryKeyValue, primaryKeyType);
                Map<Object, List<Object[]>> keyResult = getByPrimaryKey(Collections.singleton(primaryKeyValue));
                List<Object[]> rows = keyResult.getOrDefault(primaryKeyValue, Collections.emptyList());
                result = Linq4j.asEnumerable(rows);
            } else {
                result = scanImpl(candidateFilters);
                if (result != null) {
                    List<Object[]> rows = result.toList();
                    RowTransformUtils.convertRowTypes(rows, runtimeFields());
                    result = Linq4j.asEnumerable(rows);
                }
            }
            if (result != null) {
                count = result.count();
            }
            return result;
        } catch (Throwable e) {
            log.error("scan table {} error", getTableName(), e);
            status = MetricsUtils.outcome(e, false);
            throw e;
        } finally {
            MetricsUtils.recordTableQuery(getTableName(), status, Consts.METRICS_TABLE_SCAN_DURATION,
                    Consts.METRICS_TABLE_SCAN_ROWS, System.nanoTime() - startTime, count);
        }
    }

    @Override
    public TableModify toModificationRel(RelOptCluster cluster, RelOptTable table, Prepare.CatalogReader catalogReader, RelNode child, TableModify.Operation operation, @Nullable List<String> updateColumnList, @Nullable List<RexNode> sourceExpressionList, boolean flattened) {
        return LogicalTableModify.create(table, catalogReader, child, operation,
                updateColumnList, sourceExpressionList, flattened);
    }

    @Override
    public <T> Queryable<T> asQueryable(QueryProvider queryProvider, SchemaPlus schema, String tableName) {
        Enumerable<Object[]> data = scan(null, Collections.emptyList());
        return (Queryable<T>) data.asQueryable();
    }

    @Override
    public Type getElementType() {
        return Object[].class;
    }

    @Override
    public Expression getExpression(SchemaPlus schema, String tableName, Class clazz) {
        return Schemas.tableExpression(schema, getElementType(),
                tableName, clazz);
    }

    public abstract int getPrimaryKeyIndex();

    // Only runtime conversions use the default factory. Planning still uses the caller's factory.
    private List<RelDataTypeField> runtimeFields() {
        List<RelDataTypeField> fields = runtimeFields;
        if (fields == null) {
            fields = getRowType(new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT)).getFieldList();
            runtimeFields = fields;
        }
        return fields;
    }

    public SqlTypeName getPrimaryKeyType() {
        return runtimeFields().get(getPrimaryKeyIndex()).getType().getSqlTypeName();
    }

    public abstract Map<Object, List<Object[]>> getByPrimaryKeyImpl(Set<Object> keySet);

    protected void initCacheIfConfigured(Integer maxSize, Integer ttlSeconds) {
        if (maxSize != null && ttlSeconds != null) {
            initCache(maxSize, ttlSeconds);
        }
    }

    public void initCache(int maxSize, long expireAfterWrite) {
        if (maxSize <= 0 || expireAfterWrite <= 0) {
            return;
        }
        cache = new KvTableCache(maxSize, expireAfterWrite);
        registerCacheMetrics();
    }

    public Map<Object, List<Object[]>> getByPrimaryKey(Set<Object> keySet) {
        long startTime = System.nanoTime();
        String status = "success";
        int totalCount = keySet.size();

        try {
            SqlTypeName primaryKeyType = getPrimaryKeyType();
            Set<Object> convertedKeySet = RowTransformUtils.convertKeySet(keySet, primaryKeyType);
            totalCount = convertedKeySet.size();

            Map<Object, List<Object[]>> result = cache == null
                    ? loadRowsByPrimaryKey(convertedKeySet, primaryKeyType)
                    : cache.getAll(convertedKeySet, keys -> loadRowsByPrimaryKey(keys, primaryKeyType));
            MetricsUtils.recordPrimaryKeyResult(getTableName(), convertedKeySet, result);
            return result;
        } catch (Throwable e) {
            log.error("getByPrimaryKey table {} error", getTableName(), e);
            status = MetricsUtils.outcome(e, false);
            throw e;
        } finally {
            MetricsUtils.recordTableQuery(getTableName(), status, Consts.METRICS_TABLE_GET_BY_PRIMARY_KEY_DURATION,
                    Consts.METRICS_TABLE_GET_BY_PRIMARY_KEY_KEYS, System.nanoTime() - startTime, totalCount);
        }
    }

    private Map<Object, List<Object[]>> loadRowsByPrimaryKey(Set<Object> keys, SqlTypeName primaryKeyType) {
        Map<Object, List<Object[]>> result = RowTransformUtils.convertMapKeys(
                MetricsUtils.measurePrimaryKeyLoad(getTableName(), () -> getByPrimaryKeyImpl(keys)), primaryKeyType);
        List<RelDataTypeField> fields = runtimeFields();
        for (List<Object[]> rows : result.values()) {
            RowTransformUtils.convertRowTypes(rows, fields);
        }
        return result;
    }

    /** Returns unexpired cached rows for the requested primary keys without querying the backend. */
    public Map<Object, List<Object[]>> getCachedByPrimaryKey(Set<Object> keySet) {
        if (cache == null || keySet.isEmpty()) {
            return Collections.emptyMap();
        }
        Set<Object> convertedKeys = RowTransformUtils.convertKeySet(keySet, getPrimaryKeyType());
        return cache.getAllPresent(convertedKeys);
    }

    public void invalidateCache(Object[] row) {
        if (cache == null) {
            return;
        }
        int pkIndex = getPrimaryKeyIndex();
        if (pkIndex < row.length && row[pkIndex] != null) {
            SqlTypeName primaryKeyType = getPrimaryKeyType();
            Object primaryKeyValue = RowTransformUtils.convertScalar(row[pkIndex], primaryKeyType);
            cache.invalidate(primaryKeyValue);
        }
    }

    public boolean onlyFilterByPrimaryKey() {
        return true;
    }
}
