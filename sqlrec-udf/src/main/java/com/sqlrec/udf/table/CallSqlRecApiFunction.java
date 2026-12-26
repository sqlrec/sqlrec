package com.sqlrec.udf.table;

import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.common.rest.ExecuteData;
import com.sqlrec.common.rest.SqlRecApiClient;
import com.sqlrec.common.runtime.ReadonlyContext;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.JsonRows;
import com.sqlrec.common.utils.RowTransformUtils;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class CallSqlRecApiFunction {
    private final RemoteFunctionClient client;

    public CallSqlRecApiFunction() {
        this(SqlRecApiClient::callFunctionApi);
    }

    public CallSqlRecApiFunction(RemoteFunctionClient client) {
        this.client = Objects.requireNonNull(client, "client");
    }

    public CacheTable evaluate(ReadonlyContext context, String url, CacheTable... tables) {
        if (context == null) {
            throw new IllegalArgumentException("context cannot be null");
        }
        if (url == null || url.isEmpty()) {
            throw new IllegalArgumentException("url is null or empty");
        }
        if (tables == null || tables.length == 0) {
            throw new IllegalArgumentException("at least one input table is required");
        }

        // build inputs: key = table name (matches remote SQL function input placeholder)
        Map<String, List<Map<String, Object>>> inputs = new LinkedHashMap<>();
        for (CacheTable table : tables) {
            if (table == null) {
                throw new IllegalArgumentException("input table cannot be null");
            }
            String tableName = table.getTableName();
            if (tableName == null || tableName.isEmpty()) {
                throw new IllegalArgumentException("input table has no name");
            }
            if (inputs.containsKey(tableName)) {
                throw new IllegalArgumentException("duplicate input table name: " + tableName);
            }
            var rows = table.scan(null);
            inputs.put(tableName, RowTransformUtils.convertToMapList(
                    rows == null ? List.of() : rows, table.getDataFields()));
        }

        return MetricsUtils.measureSqlRecApi(inputs,
                () -> decode(client.call(url, inputs, context.getVariables())), CacheTable::getKnownRowCount);
    }

    private static CacheTable decode(ExecuteData response) {
        List<Map<String, Object>> dataRows = response.getData();

        String msg = response.getMsg();
        if (dataRows == null || (dataRows.isEmpty() && msg != null && !msg.isBlank())) {
            throw new RuntimeException("remote sqlrec api call failed: "
                    + (msg == null || msg.isBlank() ? "remote api response is missing data" : msg));
        }

        List<RelDataTypeField> dataFields = JsonRows.inferFields(dataRows);

        var outputSchema = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT).createStructType(dataFields);
        List<Object[]> outRows = new ArrayList<>(dataRows.size());
        for (Map<String, Object> rowMap : dataRows) {
            outRows.add(JsonRows.decode(rowMap, outputSchema));
        }

        return CacheTable.fromRows("output", outRows, dataFields);
    }

    @FunctionalInterface
    public interface RemoteFunctionClient {
        ExecuteData call(
                String url,
                Map<String, List<Map<String, Object>>> data,
                Map<String, String> params);
    }
}
