package com.sqlrec.runtime;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.SchemaUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.*;

public class CacheTableBindable extends ForwardingBindable {
    private final String tableName;
    private final BindableInterface bindable;

    public CacheTableBindable(String tableName, BindableInterface bindable) {
        this.tableName = NodeUtils.normalizeTableName(tableName);
        this.bindable = bindable;

        List<RelDataTypeField> bindableFields = bindable.getReturnDataFields();
        if (bindableFields == null || bindableFields.isEmpty()) {
            throw new RuntimeException("bindable return data fields is null or empty");
        }
    }

    @Override
    protected BindableInterface metadataDelegate() {
        return bindable;
    }

    @Override
    public Enumerable<Object[]> bind(ExecuteContextImpl context) {
        Enumerable<Object[]> enumerable = bindable.bind(context);
        // Finish lazy results inside the execution budget, before publishing any table.
        List<Object[]> rows = enumerable == null ? Collections.emptyList() : enumerable.toList();
        CacheTable table = CacheTable.fromRows(tableName, rows, getCacheTableDataFields());
        return publishResult(context, table, getSql(), rows.size());
    }

    static Enumerable<Object[]> publishFailure(ExecuteContextImpl context, BindableInterface statement) {
        CacheTable table = CacheTable.failed(statement.getCacheTableName(), statement.getCacheTableDataFields());
        return publishResult(context, table, statement.getSql(), 0);
    }

    private static Enumerable<Object[]> publishResult(
            ExecuteContextImpl context, CacheTable table, String sql, long count
    ) {
        table.setCreateSql(sql);
        publish(context, table);
        return Linq4j.singletonEnumerable(new Object[]{table.getTableName(), count});
    }

    void ensureTable(ExecuteContextImpl context) {
        publish(context, new CacheTable(tableName, Linq4j.emptyEnumerable(), getCacheTableDataFields()), true);
    }

    static void publish(ExecuteContextImpl context, CacheTable table) {
        publish(context, table, false);
    }

    // All runtime cache writes, including recovery and missing ELSE tables, enter here.
    private static void publish(ExecuteContextImpl context, CacheTable table, boolean ifAbsent) {
        CalciteSchema schema = context.getSchema();
        synchronized (schema) {
            if (context.isCancelled()) {
                throw new RuntimeException("cache table " + table.getTableName() + " execution cancelled");
            }
            if (ifAbsent) {
                CacheTable existing = SchemaUtils.tryGetCacheTable(table.getTableName(), schema);
                if (existing != null) {
                    DataTypeUtils.checkTableSchemaSame(table.getDataFields(), existing.getDataFields());
                    return;
                }
            }
            schema.add(table.getTableName(), table);
        }
    }

    @Override
    public List<RelDataTypeField> getReturnDataFields() {
        return Arrays.asList(
                DataTypeUtils.getRelDataTypeField("table_name", 0, SqlTypeName.VARCHAR),
                DataTypeUtils.getRelDataTypeField("count", 1, SqlTypeName.BIGINT)
        );
    }

    @Override
    public Set<String> getWriteTables() {
        Set<String> writeTables = new HashSet<>(bindable.getWriteTables());
        writeTables.add(tableName);
        return writeTables;
    }

    @Override
    public String getCacheTableName() {
        return tableName;
    }

    @Override
    public List<RelDataTypeField> getCacheTableDataFields() {
        return bindable.getReturnDataFields();
    }
}
