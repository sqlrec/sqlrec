package com.sqlrec.db;

import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.entity.SqlFunction;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@Tag("integration")
public class MetadataAccessTest {
    @Test
    public void testInsertSqlFunction() {
        MetadataAccess db = MetadataAccessFactory.getInstance();
        SqlFunction sqlFunction = new SqlFunction();
        String name = "test_function_" + UUID.randomUUID().toString().replace("-", "");
        sqlFunction.setName(name);
        sqlFunction.setSqlList("[\"select 1\"]");
        sqlFunction.setCreatedAt(1000L);
        sqlFunction.setUpdatedAt(1000L);
        try {
            assertNull(db.getSqlFunction(name));
            db.insertSqlFunction(sqlFunction);
            assertFunctionEquals(sqlFunction, db.getSqlFunction(name));

            SqlFunction updated = new SqlFunction();
            updated.setName(name);
            updated.setSqlList("[\"select 2\"]");
            updated.setCreatedAt(sqlFunction.getCreatedAt());
            updated.setUpdatedAt(2000L);
            db.upsertSqlFunction(updated);
            assertFunctionEquals(updated, db.getSqlFunction(name));

            db.deleteSqlFunction(name);
            assertNull(db.getSqlFunction(name));
        } finally {
            db.deleteSqlFunction(name);
        }
    }

    @Test
    public void testInsertSqlApi() {
        MetadataAccess db = MetadataAccessFactory.getInstance();
        SqlApi sqlApi = new SqlApi();
        String name = "test_api_" + UUID.randomUUID().toString().replace("-", "");
        sqlApi.setName(name);
        sqlApi.setFunctionName("first_function");
        sqlApi.setCreatedAt(1000L);
        sqlApi.setUpdatedAt(1000L);
        try {
            assertNull(db.getSqlApi(name));
            db.insertSqlApi(sqlApi);
            assertApiEquals(sqlApi, db.getSqlApi(name));

            SqlApi updated = new SqlApi();
            updated.setName(name);
            updated.setFunctionName("second_function");
            updated.setCreatedAt(sqlApi.getCreatedAt());
            updated.setUpdatedAt(2000L);
            db.upsertSqlApi(updated);
            assertApiEquals(updated, db.getSqlApi(name));

            db.deleteSqlApi(name);
            assertNull(db.getSqlApi(name));
        } finally {
            db.deleteSqlApi(name);
        }
    }

    @Test
    void postgresUpsertsReplaceDefinitionsWithoutReplacingCreationTimes() {
        MetadataAccess db = MetadataAccessFactory.getInstance();
        String modelName = "test_model_" + UUID.randomUUID().toString().replace("-", "");
        String serviceName = "test-service-" + UUID.randomUUID().toString().substring(0, 12);
        String originalDdl = "CREATE MODEL " + modelName + " (features BIGINT)";
        String updatedDdl = "CREATE MODEL " + modelName + " (features DOUBLE)";
        Model model = Model.create(modelName, originalDdl);
        model.setCreatedAt(1000L);
        model.setUpdatedAt(1000L);
        var checkpoint = new Checkpoint();
        checkpoint.setModelName(modelName);
        checkpoint.setCheckpointName("v1");
        checkpoint.setModelDdl(originalDdl);
        checkpoint.setDdl("TRAIN MODEL " + modelName + " CHECKPOINT='v1'");
        checkpoint.setYaml("kind: Job");
        checkpoint.setCheckpointType("train");
        checkpoint.setStatus("created");
        checkpoint.setCreatedAt(1000L);
        checkpoint.setUpdatedAt(1000L);
        var service = new Service();
        service.setName(serviceName);
        service.setModelName(modelName);
        service.setModelDdl(originalDdl);
        service.setCheckpointName("v1");
        service.setDdl("CREATE SERVICE `" + serviceName + "` ON MODEL " + modelName + " CHECKPOINT='v1'");
        service.setYaml("kind: Deployment");
        service.setUrl("http://first.example");
        service.setCreatedAt(1000L);
        service.setUpdatedAt(1000L);
        try {
            db.upsertModel(model);
            db.upsertCheckpoint(checkpoint);
            db.upsertService(service);
            assertEquals(originalDdl, db.getModel(modelName).getDdl());
            assertEquals("created", db.getCheckpoint(modelName, "v1").getStatus());
            assertEquals("http://first.example", db.getService(serviceName).getUrl());

            model.setDdl(updatedDdl);
            model.setCreatedAt(2000L);
            model.setUpdatedAt(2000L);
            checkpoint.setModelDdl(updatedDdl);
            checkpoint.setStatus("succeeded");
            checkpoint.setCreatedAt(2000L);
            checkpoint.setUpdatedAt(2000L);
            service.setModelDdl(updatedDdl);
            service.setUrl("http://updated.example");
            service.setCreatedAt(2000L);
            service.setUpdatedAt(2000L);
            db.upsertModel(model);
            db.upsertCheckpoint(checkpoint);
            db.upsertService(service);

            Model savedModel = db.getModel(modelName);
            assertEquals(updatedDdl, savedModel.getDdl());
            assertEquals(1000L, savedModel.getCreatedAt());
            assertEquals(2000L, savedModel.getUpdatedAt());
            Checkpoint savedCheckpoint = db.getCheckpoint(modelName, "v1");
            assertEquals(updatedDdl, savedCheckpoint.getModelDdl());
            assertEquals("succeeded", savedCheckpoint.getStatus());
            assertEquals(1000L, savedCheckpoint.getCreatedAt());
            assertEquals(2000L, savedCheckpoint.getUpdatedAt());
            assertEquals(1, db.getCheckpointCountByModelName(modelName));
            Service savedService = db.getService(serviceName);
            assertEquals(updatedDdl, savedService.getModelDdl());
            assertEquals("http://updated.example", savedService.getUrl());
            assertEquals(1000L, savedService.getCreatedAt());
            assertEquals(2000L, savedService.getUpdatedAt());
        } finally {
            db.deleteService(serviceName);
            db.deleteCheckpoint(modelName, "v1");
            db.deleteModel(modelName);
        }
    }

    private void assertFunctionEquals(SqlFunction expected, SqlFunction actual) {
        assertNotNull(actual);
        assertEquals(expected.getName(), actual.getName());
        assertEquals(expected.getSqlList(), actual.getSqlList());
        assertEquals(expected.getCreatedAt(), actual.getCreatedAt());
        assertEquals(expected.getUpdatedAt(), actual.getUpdatedAt());
    }

    private void assertApiEquals(SqlApi expected, SqlApi actual) {
        assertNotNull(actual);
        assertEquals(expected.getName(), actual.getName());
        assertEquals(expected.getFunctionName(), actual.getFunctionName());
        assertEquals(expected.getCreatedAt(), actual.getCreatedAt());
        assertEquals(expected.getUpdatedAt(), actual.getUpdatedAt());
    }
}
