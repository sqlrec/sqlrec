package com.sqlrec.common.schema;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Immutable table definition shared by catalog adapters and connectors. */
public final class ConnectorTableMetadata {
    private final String database;
    private final String tableName;
    private final Map<String, String> options;
    private final List<FieldSchema> fieldSchemas;
    private final List<String> primaryKeyColumns;

    public ConnectorTableMetadata(
            String database, String tableName, Map<String, String> options,
            List<FieldSchema> fieldSchemas, List<String> primaryKeyColumns) {
        this.database = database;
        this.tableName = tableName;
        this.options = Collections.unmodifiableMap(new LinkedHashMap<>(options));
        this.fieldSchemas = List.copyOf(fieldSchemas);
        this.primaryKeyColumns = List.copyOf(primaryKeyColumns);
    }

    public String getDatabase() {
        return database;
    }

    public String getTableName() {
        return tableName;
    }

    public Map<String, String> getOptions() {
        return options;
    }

    public List<FieldSchema> getFieldSchemas() {
        return fieldSchemas;
    }

    /** Empty for tables without a primary key. */
    public List<String> getPrimaryKeyColumns() {
        return primaryKeyColumns;
    }

    /** For connectors that require a single-column key. */
    public String requireSinglePrimaryKey() {
        if (primaryKeyColumns.isEmpty()) {
            throw new IllegalArgumentException("Table " + tableName + " has no primary key");
        }
        if (primaryKeyColumns.size() != 1) {
            throw new IllegalArgumentException("Table " + tableName + " primary key must be single column");
        }
        return primaryKeyColumns.get(0);
    }

    public int getPrimaryKeyIndex() {
        String primaryKey = requireSinglePrimaryKey();
        for (int i = 0; i < fieldSchemas.size(); i++) {
            if (fieldSchemas.get(i).getName().equalsIgnoreCase(primaryKey)) {
                return i;
            }
        }
        throw new IllegalArgumentException("Table primary key " + primaryKey + " not found");
    }
}
