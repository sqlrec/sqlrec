package com.sqlrec.common.schema;

import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.schema.ScannableTable;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.util.List;

public class CacheTable extends SqlRecTable implements ScannableTable {
    private final Enumerable<Object[]> enumerable;
    private final List<RelDataTypeField> dataFields;
    private final boolean ready;

    public CacheTable(String tableName, Enumerable<Object[]> enumerable, List<RelDataTypeField> dataFields) {
        this(tableName, enumerable, dataFields, true);
    }

    private CacheTable(String tableName, Enumerable<Object[]> enumerable, List<RelDataTypeField> dataFields,
            boolean ready) {
        this.name = tableName;
        this.enumerable = enumerable;
        this.dataFields = dataFields;
        this.ready = ready;
    }

    /** A failed or skipped branch is empty but distinct from a successful empty result. */
    public static CacheTable failed(String tableName, List<RelDataTypeField> fields) {
        return new CacheTable(tableName, Linq4j.emptyEnumerable(), fields, false);
    }

    public boolean isReady() {
        return ready;
    }

    /** Creates a schema-only table for compilation. */
    public static CacheTable placeholder(String tableName, List<RelDataTypeField> fields) {
        return new CacheTable(tableName, null, fields);
    }

    /** Wraps a list of rows without copying it. */
    public static CacheTable fromRows(String tableName, List<Object[]> rows, List<RelDataTypeField> dataFields) {
        return new CacheTable(tableName, Linq4j.asEnumerable(rows), dataFields);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory) {
        return typeFactory.createStructType(dataFields);
    }

    @Override
    public Enumerable<@Nullable Object[]> scan(DataContext root) {
        if (enumerable == null) {
            return Linq4j.emptyEnumerable();
        }
        return enumerable;
    }

    public List<RelDataTypeField> getDataFields() {
        return dataFields;
    }
}
