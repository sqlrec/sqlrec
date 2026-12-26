package com.sqlrec.frontend.rest;

import com.sqlrec.common.rest.ExecuteData;
import com.sqlrec.common.rest.ExecuteDataList;
import com.sqlrec.common.rest.RequestData;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.executor.SqlExecutor;
import com.sqlrec.frontend.utils.RestUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

public class RestSqlExecutor {
    public static ExecuteDataList execute(String requestBody) throws Exception {
        RequestData request = RestUtils.parseRequestData(requestBody,
                "request body is required; expected JSON with a non-empty sqls array",
                "request body must be a JSON object with a non-empty sqls array");
        List<String> sqls = request.getSqls();
        if (sqls == null || sqls.isEmpty()) {
            throw new IllegalArgumentException("sqls must be a non-empty array");
        }

        SqlExecutor sqlExecutor = new SqlExecutor();
        sqlExecutor.setExecuteParams(request.getParams());

        int lastStatement = sqls.size() - 1;
        while (lastStatement >= 0 && StringUtils.isBlank(sqls.get(lastStatement))) {
            lastStatement--;
        }
        List<ExecuteData> results = new ArrayList<>(sqls.size());
        for (int index = 0; index < sqls.size(); index++) {
            ExecuteData result = executeSingleSql(sqlExecutor, sqls.get(index), index, index == lastStatement);
            results.add(result);
            if (result.getMsg() != null) {
                break;
            }
        }
        ExecuteDataList response = new ExecuteDataList();
        response.setData(results);
        return response;
    }

    private static ExecuteData executeSingleSql(SqlExecutor sqlExecutor, String sql, int index, boolean lastStatement) {
        try {
            return RestMetrics.measureSql(sqlExecutor.getExecuteContext(), sql,
                    () -> runStatement(sqlExecutor, sql, index, lastStatement));
        } catch (Exception e) {
            ExecuteData executeData = new ExecuteData();
            executeData.setMsg("sqls[" + index + "] failed: "
                    + RestUtils.errorMessage(e, "SQL execution failed"));
            return executeData;
        }
    }

    private static ExecuteData runStatement(SqlExecutor sqlExecutor, String sql, int index, boolean lastStatement)
            throws Exception {
        ExecuteData executeData = new ExecuteData();
        if (StringUtils.isBlank(sql)) {
            executeData.setMsg("sqls[" + index + "] is null or empty; skipped execution");
            return executeData;
        }
        CacheTable result = sqlExecutor.executeSql(sql);
        if (lastStatement) {
            sqlExecutor.requireCompleteFunctionDefinition();
        }
        executeData.setData(RestUtils.sqlRows(result));
        if (SqlRecConfigs.EXECUTE_RESULT_INCLUDE_PARAMS.getValue()) {
            executeData.setParams(sqlExecutor.getExecuteContext().getVariables());
        }
        return executeData;
    }
}
