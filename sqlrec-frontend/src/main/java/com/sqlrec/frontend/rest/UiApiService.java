package com.sqlrec.frontend.rest;

import com.sqlrec.compiler.CompileManager;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.entity.SqlFunction;
import com.sqlrec.runtime.SqlFunctionBindable;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

final class UiApiService {
    private final MetadataAccess metadataAccess;

    UiApiService() {
        this(MetadataAccessFactory.getInstance());
    }

    UiApiService(MetadataAccess metadataAccess) {
        this.metadataAccess = Objects.requireNonNull(metadataAccess, "metadataAccess");
    }

    List<Map<String, Object>> listFunctions() {
        return toItems(metadataAccess.getSqlFunctionList(), SqlFunction::getName);
    }

    List<Map<String, String>> getFunction(String name) {
        SqlFunction function = metadataAccess.getSqlFunction(name);
        return function == null ? null : UiMetadataFormatter.functionRows(function);
    }

    Map<String, Object> getFunctionDag(String functionName) throws Exception {
        SqlFunctionBindable sqlFunctionBindable = new CompileManager().findSqlFunction(functionName);
        if (sqlFunctionBindable == null) {
            return null;
        }

        return FunctionDagBuilder.build(sqlFunctionBindable);
    }

    List<Map<String, Object>> listDatabases() throws Exception {
        return toItems(metadataAccess.getDatabases(), Function.identity());
    }

    List<Map<String, Object>> listTables(String database) throws Exception {
        return metadataAccess.getTables(database).stream()
                .map(UiMetadataFormatter::tableSummary)
                .collect(Collectors.toList());
    }

    Map<String, Object> getTable(String database, String tableName) throws Exception {
        try {
            var table = metadataAccess.getTable(database, tableName);
            return table == null ? null : UiMetadataFormatter.tableDetails(table);
        } catch (NoSuchObjectException e) {
            return null;
        }
    }

    List<Map<String, Object>> listApis() {
        return toItems(metadataAccess.getSqlApiList(), SqlApi::getName);
    }

    Map<String, Object> getApi(String name) {
        SqlApi api = metadataAccess.getSqlApi(name);
        return api == null ? null : UiMetadataFormatter.apiDetails(api);
    }

    List<Map<String, Object>> listModels() {
        return toItems(metadataAccess.getModelList(), Model::getName);
    }

    Map<String, Object> getModel(String name) throws Exception {
        Model model = metadataAccess.getModel(name);
        return model == null ? null : UiMetadataFormatter.modelDetails(model);
    }

    Map<String, Object> listCheckpoints(String modelName, int page, int pageSize) {
        int total = metadataAccess.getCheckpointCountByModelName(modelName);
        List<Map<String, Object>> items = metadataAccess
                .getCheckpointListByModelNamePaged(modelName, page, pageSize)
                .stream()
                .map(UiMetadataFormatter::checkpointSummary)
                .collect(Collectors.toList());

        Map<String, Object> result = new HashMap<>();
        result.put("items", items);
        result.put("total", total);
        result.put("page", page);
        result.put("pageSize", pageSize);
        result.put("totalPages", (int) Math.ceil((double) total / pageSize));
        return result;
    }

    Map<String, Object> getCheckpoint(String modelName, String checkpointName) {
        Checkpoint checkpoint = metadataAccess.getCheckpoint(modelName, checkpointName);
        return checkpoint == null ? null : UiMetadataFormatter.checkpointDetails(checkpoint);
    }

    List<Map<String, Object>> listServices() {
        return toItems(metadataAccess.getServiceList(), Service::getName);
    }

    Map<String, Object> getService(String name) throws Exception {
        Service service = metadataAccess.getService(name);
        return service == null ? null : UiMetadataFormatter.serviceDetails(service);
    }

    private static <T> List<Map<String, Object>> toItems(List<T> values, Function<T, String> nameFunction) {
        return values.stream()
                .map(nameFunction)
                .map(UiMetadataFormatter::createNamedItem)
                .collect(Collectors.toList());
    }
}
