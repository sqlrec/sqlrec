package com.sqlrec.common.schema;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Immutable execution metadata for connector tables with a single-column primary key. */
public final class ConnectorTableMetadata {
    private final String database;
    private final String tableName;
    private final Map<String, String> options;
    private final List<FieldSchema> fieldSchemas;
    private final String primaryKey;
    private final int primaryKeyIndex;

    public ConnectorTableMetadata(
            String database, String tableName, Map<String, String> options,
            List<FieldSchema> fieldSchemas, String primaryKey) {
        this.database = database;
        this.tableName = tableName;
        this.options = Collections.unmodifiableMap(new LinkedHashMap<>(options));
        this.fieldSchemas = List.copyOf(fieldSchemas);
        this.primaryKey = primaryKey;
        this.primaryKeyIndex = findPrimaryKeyIndex(this.fieldSchemas, primaryKey);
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

    public String getPrimaryKey() {
        return primaryKey;
    }

    public int getPrimaryKeyIndex() {
        return primaryKeyIndex;
    }

    private static int findPrimaryKeyIndex(List<FieldSchema> fields, String primaryKey) {
        for (int i = 0; i < fields.size(); i++) {
            if (fields.get(i).getName().equalsIgnoreCase(primaryKey)) {
                return i;
            }
        }
        throw new IllegalArgumentException("Table primary key " + primaryKey + " not found");
    }
}
