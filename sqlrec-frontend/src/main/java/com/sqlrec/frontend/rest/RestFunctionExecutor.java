package com.sqlrec.frontend.rest;

import com.sqlrec.common.rest.ExecuteData;
import com.sqlrec.common.rest.RequestData;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.RowTransformUtils;
import com.sqlrec.common.internal.utils.ResourceNames;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.SqlApiCache;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.frontend.utils.RestUtils;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.runtime.ProxyAllBindable;
import com.sqlrec.runtime.SqlFunctionBindable;
import com.sqlrec.runtime.SqlFunctionBindable.InputTable;
import com.sqlrec.schema.CalciteSchemaFactory;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

public class RestFunctionExecutor {
    private static final Logger logger = LoggerFactory.getLogger(RestFunctionExecutor.class);

    public static ExecuteData execute(String apiName, String requestBody) throws Exception {
        if (StringUtils.isBlank(apiName)) {
            throw new IllegalArgumentException("API name is required");
        }
        String name = ResourceNames.normalize(apiName);
        RequestData request = RestMetrics.prepare("parse",
                () -> RestUtils.parseRequestData(requestBody, "request body is required; expected a JSON object",
                        "request body must be a JSON object"));
        SqlFunctionBindable function = RestMetrics.prepare("lookup", () -> findFunction(name));
        ExecuteContextImpl context = RestMetrics.prepare("input", name, request.getParams(),
                () -> createExecuteContext(request, function, name));
        try {
            return RestMetrics.measureApi(name, context, () -> executeFunction(name, function, context));
        } catch (Exception e) {
            logger.error("execute function error", e);
            context.cancel();
            throw new RuntimeException("failed to execute API '" + name + "': "
                    + RestUtils.errorMessage(e, "function execution failed"), e);
        }
    }

    private static SqlFunctionBindable findFunction(String apiName) throws Exception {
        SqlApi api = SqlApiCache.get(apiName);
        SqlFunctionBindable function = new CompileManager().findSqlFunction(api.getFunctionName());
        if (function == null) {
            throw new IllegalStateException("function '" + api.getFunctionName()
                    + "' configured for API '" + apiName + "' was not found");
        }
        return function;
    }

    private static ExecuteContextImpl createExecuteContext(RequestData request, SqlFunctionBindable function,
                                                         String api) throws Exception {
        CalciteSchema schema = CalciteSchemaFactory.createCalciteSchema();
        addTableToSchema(schema, function, request, api);
        ExecuteContextImpl context = new ExecuteContextImpl(schema);
        if (request.getParams() != null) {
            request.getParams().forEach(context::setVariable);
        }
        return context;
    }

    private static ExecuteData executeFunction(
            String apiName, SqlFunctionBindable function, ExecuteContextImpl context) {
        ExecuteData result = new ExecuteData();
        BindableInterface bindable = ProxyAllBindable.wrap(function);
        Enumerable<Object[]> rows = bindable.bind(context);
        if (SqlRecConfigs.EXECUTE_RESULT_INCLUDE_PARAMS.getValue()) {
            result.setParams(context.getVariables());
        }
        if (rows != null) {
            result.setData(RestUtils.functionRows(rows, bindable.getReturnDataFields()));
        } else {
            result.setMsg("API '" + apiName + "' returned no result");
        }
        return result;
    }

    private static void addTableToSchema(
            CalciteSchema schema, SqlFunctionBindable sqlFunctionBindable,
            RequestData request, String api) throws Exception {
        var params = request.getData();
        for (InputTable input : sqlFunctionBindable.getInputTables()) {
            String tableName = input.name();
            List<RelDataTypeField> dataFields = input.fields();

            if (params == null) {
                throw new IllegalArgumentException("data is required for input table '" + tableName + "'");
            }
            List<Map<String, Object>> rows = params.get(tableName);
            if (rows == null) {
                String reason = params.containsKey(tableName) ? " must be an array" : " is missing from data";
                throw new IllegalArgumentException("input table '" + tableName + "'" + reason);
            }

            Enumerable<Object[]> enumerable = RowTransformUtils.convertDataToEnumerable(rows, dataFields);
            CacheTable cacheTable = new CacheTable(tableName, enumerable, dataFields, rows.size());
            schema.add(tableName, cacheTable);
            RestMetrics.recordInput(request.getParams(), api, tableName, rows.size());
        }
    }
}
