package com.sqlrec.frontend.rest;

import com.sqlrec.common.internal.utils.JsonUtils;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.local.InMemoryStoreAccess;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.entity.SqlFunction;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class UiApiServiceTest {

    @Test
    void displaysSqlFunctionStatementsFromJsonArray() {
        MetadataAccess metadataAccess = mock(MetadataAccess.class);
        SqlFunction function = new SqlFunction();
        function.setName("example");
        function.setSqlList(JsonUtils.toJson(List.of(
                "create sql function example",
                "return select 'a;b' as value")));
        when(metadataAccess.getSqlFunction("example")).thenReturn(function);

        List<Map<String, String>> rows = new UiApiService(metadataAccess).getFunction("example");

        assertEquals(Map.of("col_name", "SQL 1:", "data_type", "create sql function example"), rows.get(6));
        assertEquals(Map.of("col_name", "SQL 2:", "data_type", "return select 'a;b' as value"), rows.get(7));
        assertEquals(8, rows.size());
    }

    @Test
    void mapsDatabasesToUiItems() throws Exception {
        MetadataAccess metadataAccess = mock(MetadataAccess.class);
        when(metadataAccess.getDatabases()).thenReturn(List.of("default", "analytics"));

        UiApiService service = new UiApiService(metadataAccess);

        assertEquals(
                List.of(
                        Map.of("id", "default", "name", "default"),
                        Map.of("id", "analytics", "name", "analytics")),
                service.listDatabases());
    }

    @Test
    void buildsCheckpointPageFromMetadata() {
        MetadataAccess metadataAccess = mock(MetadataAccess.class);
        var checkpoint = new Checkpoint();
        checkpoint.setModelName("model");
        checkpoint.setCheckpointName("v2");
        checkpoint.setCheckpointType("train");
        checkpoint.setStatus("succeeded");
        checkpoint.setDdl("TRAIN MODEL model CHECKPOINT='v2'");
        checkpoint.setModelDdl("CREATE MODEL model (id BIGINT)");
        checkpoint.setYaml("kind: Job");
        when(metadataAccess.getCheckpointCountByModelName("model")).thenReturn(21);
        when(metadataAccess.getCheckpointListByModelNamePaged("model", 2, 10))
                .thenReturn(List.of(checkpoint));
        when(metadataAccess.getCheckpoint("model", "v2")).thenReturn(checkpoint);

        UiApiService service = new UiApiService(metadataAccess);
        Map<String, Object> result = service.listCheckpoints("model", 2, 10);

        var items = assertInstanceOf(List.class, result.get("items"));
        assertEquals(1, items.size());
        var summary = assertInstanceOf(Map.class, items.get(0));
        assertEquals("v2", summary.get("checkpointName"));
        assertEquals("train", summary.get("checkpointType"));
        assertEquals("succeeded", summary.get("status"));
        assertEquals(21, result.get("total"));
        assertEquals(2, result.get("page"));
        assertEquals(10, result.get("pageSize"));
        assertEquals(3, result.get("totalPages"));
        verify(metadataAccess).getCheckpointListByModelNamePaged("model", 2, 10);

        var detail = service.getCheckpoint("model", "v2");
        assertEquals("model", detail.get("modelName"));
        assertEquals(checkpoint.getDdl(), detail.get("ddl"));
        assertEquals(checkpoint.getModelDdl(), detail.get("modelDdl"));
        assertEquals(checkpoint.getYaml(), detail.get("yaml"));
    }

    @Test
    void listsAndDescribesModelsApisAndServicesFromStoredDefinitions() throws Exception {
        var metadata = new MetadataAccess(null, new InMemoryStoreAccess(List.of(), List.of(), List.of()), null);
        String modelDdl = "CREATE MODEL ranking (item_id BIGINT) "
                + "WITH ('model'='external', 'output_columns'='score:DOUBLE')";
        metadata.insertModel(Model.create("ranking", modelDdl));
        metadata.insertSqlApi(SqlApi.create("recommend", "rank_function"));
        var deployment = new Service();
        deployment.setName("rank-service");
        deployment.setModelName("ranking");
        deployment.setModelDdl(modelDdl);
        deployment.setCheckpointName("v2");
        deployment.setDdl("CREATE SERVICE rank_service ON MODEL ranking");
        deployment.setYaml("kind: Deployment");
        deployment.setUrl("http://rank-service:8080");
        metadata.insertService(deployment);
        var api = new UiApiService(metadata);

        assertEquals(List.of(Map.of("id", "ranking", "name", "ranking")), api.listModels());
        var model = api.getModel("ranking");
        assertEquals(modelDdl, model.get("ddl"));
        assertRow(model, "item_id", "BIGINT");
        assertRow(model, "score", "DOUBLE");

        assertEquals(List.of(Map.of("id", "recommend", "name", "recommend")), api.listApis());
        assertRow(api.getApi("recommend"), "Function Name:", "rank_function");

        assertEquals(List.of(Map.of("id", "rank-service", "name", "rank-service")), api.listServices());
        var service = api.getService("rank-service");
        assertEquals(deployment.getDdl(), service.get("ddl"));
        assertEquals(deployment.getYaml(), service.get("yaml"));
        assertRow(service, "Checkpoint Name:", "v2");
        assertRow(service, "URL:", "http://rank-service:8080");
        assertRow(service, "score", "DOUBLE");
    }

    private static void assertRow(Map<String, Object> detail, String label, String value) {
        assertTrue(assertInstanceOf(List.class, detail.get("tableData"))
                .contains(Map.of("col_name", label, "data_type", value)), label);
    }
}
