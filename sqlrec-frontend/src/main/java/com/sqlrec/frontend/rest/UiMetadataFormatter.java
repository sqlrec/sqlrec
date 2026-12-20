package com.sqlrec.frontend.rest;

import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.internal.utils.HiveTableUtils;
import com.sqlrec.common.internal.utils.JsonUtils;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.entity.SqlFunction;
import com.sqlrec.utils.ModelUtils;
import org.apache.hadoop.hive.metastore.api.Table;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.sqlrec.utils.ModelUtils.formatTimestamp;

/** Formats metadata for the UI without querying the catalog. */
final class UiMetadataFormatter {
    private UiMetadataFormatter() {
    }

    static List<Map<String, String>> functionRows(SqlFunction function) {
        List<Map<String, String>> rows = new ArrayList<>();
        rows.add(createRow("# Function Information", ""));
        rows.add(createRow("Function Name:", function.getName()));
        rows.add(createRow("Created At:", formatTimestamp(function.getCreatedAt())));
        rows.add(createRow("Updated At:", formatTimestamp(function.getUpdatedAt())));
        rows.add(createRow("", ""));
        rows.add(createRow("# SQL Statements", ""));
        List<String> sqlStatements = function.getSqlList() == null
                ? null : JsonUtils.parseStringList(function.getSqlList());
        if (sqlStatements == null || sqlStatements.isEmpty()) {
            rows.add(createRow("(none)", ""));
            return rows;
        }

        int statementNumber = 1;
        for (String statement : sqlStatements) {
            if (statement != null && !statement.isBlank()) {
                rows.add(createRow("SQL " + statementNumber++ + ":", statement.trim()));
            }
        }
        return rows;
    }

    static Map<String, Object> tableSummary(Table table) {
        Map<String, Object> item = createNamedItem(table.getTableName());
        item.put("database", table.getDbName());
        item.put("owner", table.getOwner());
        item.put("tableType", table.getTableType());
        item.put("createTime", formatTimestamp(table.getCreateTime() * 1000L));
        return item;
    }

    static Map<String, Object> tableDetails(Table table) {
        List<Map<String, String>> rows = new ArrayList<>();
        List<FieldSchema> columns = HiveTableUtils.parse(table);
        rows.add(createRow("# Columns", ""));
        rows.add(createRow("Name", "Type"));
        for (FieldSchema column : columns) {
            rows.add(createRow(column.getName(), column.getType()));
        }
        rows.add(createRow("", ""));

        if (table.getPartitionKeys() != null && !table.getPartitionKeys().isEmpty()) {
            rows.add(createRow("# Partition Keys", ""));
            rows.add(createRow("Name", "Type"));
            for (org.apache.hadoop.hive.metastore.api.FieldSchema partitionKey : table.getPartitionKeys()) {
                rows.add(createRow(partitionKey.getName(), partitionKey.getType()));
            }
            rows.add(createRow("", ""));
        }

        return tableData(rows);
    }

    static Map<String, Object> apiDetails(SqlApi api) {
        List<Map<String, String>> rows = new ArrayList<>();
        rows.add(createRow("# API Information", ""));
        rows.add(createRow("API Name:", api.getName()));
        rows.add(createRow("Function Name:", api.getFunctionName()));
        rows.add(createRow("Created At:", formatTimestamp(api.getCreatedAt())));
        rows.add(createRow("Updated At:", formatTimestamp(api.getUpdatedAt())));

        return tableData(rows);
    }

    static Map<String, Object> modelDetails(Model model) throws Exception {
        List<List<String>> rows = new ArrayList<>();
        ModelUtils.addModelInfo(rows, model);
        Map<String, Object> result = tableData(convertRowsToMap(rows));
        if (model.getDdl() != null) {
            result.put("ddl", model.getDdl());
        }
        return result;
    }

    static Map<String, Object> checkpointDetails(Checkpoint checkpoint) {
        Map<String, Object> result = checkpointSummary(checkpoint);
        result.put("modelName", checkpoint.getModelName());
        result.put("ddl", checkpoint.getDdl());
        result.put("modelDdl", checkpoint.getModelDdl());
        result.put("yaml", checkpoint.getYaml());
        return result;
    }

    static Map<String, Object> serviceDetails(Service service) throws Exception {
        List<List<String>> rows = new ArrayList<>();
        ModelUtils.addServiceInfo(rows, service);
        Map<String, Object> result = tableData(convertRowsToMap(rows));
        if (service.getYaml() != null) {
            result.put("yaml", service.getYaml());
        }
        if (service.getDdl() != null) {
            result.put("ddl", service.getDdl());
        }
        return result;
    }

    static Map<String, Object> checkpointSummary(Checkpoint checkpoint) {
        Map<String, Object> result = new HashMap<>();
        result.put("checkpointName", checkpoint.getCheckpointName());
        result.put("checkpointType", checkpoint.getCheckpointType());
        result.put("status", checkpoint.getStatus());
        result.put("createdAt", formatTimestamp(checkpoint.getCreatedAt()));
        result.put("updatedAt", formatTimestamp(checkpoint.getUpdatedAt()));
        return result;
    }

    static Map<String, Object> createNamedItem(String name) {
        Map<String, Object> item = new HashMap<>();
        item.put("id", name);
        item.put("name", name);
        return item;
    }

    private static Map<String, Object> tableData(List<?> rows) {
        Map<String, Object> result = new HashMap<>();
        result.put("tableData", rows);
        return result;
    }

    private static List<Map<String, String>> convertRowsToMap(List<List<String>> rows) {
        return rows.stream()
                .map(row -> createRow(row.get(0), row.size() > 1 ? row.get(1) : ""))
                .collect(Collectors.toList());
    }

    private static Map<String, String> createRow(String columnName, String dataType) {
        Map<String, String> row = new HashMap<>();
        row.put("col_name", columnName);
        row.put("data_type", dataType);
        return row;
    }
}
