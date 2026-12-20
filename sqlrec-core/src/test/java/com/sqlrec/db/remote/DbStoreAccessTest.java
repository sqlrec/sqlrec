package com.sqlrec.db.remote;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.entity.SqlApi;
import com.sqlrec.entity.SqlFunction;
import org.apache.ibatis.exceptions.PersistenceException;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DbStoreAccessTest {
    @Test
    void commitsFunctionAndApiWritesAndKeepsTheOriginalOnDuplicateInsert() throws Exception {
        try (var database = new DbStoreTestDatabase()) {
            database.loadDeploymentSchema();
            var metadata = new MetadataAccess(null, database.store, null);
            var function = SqlFunction.create("Rank", List.of("CREATE SQL FUNCTION rank", "RETURN"));
            metadata.insertSqlFunction(function);
            metadata.insertSqlApi(SqlApi.create("Predict", "Rank"));
            metadata.insertSqlApi(SqlApi.create("Health", "health_check"));

            var savedFunction = metadata.getSqlFunction("RANK");
            assertEquals(function.getSqlList(), savedFunction.getSqlList());
            assertEquals(function.getCreatedAt(), savedFunction.getCreatedAt());
            assertEquals(function.getUpdatedAt(), savedFunction.getUpdatedAt());
            assertEquals(List.of("rank"), metadata.getSqlFunctionList().stream().map(SqlFunction::getName).toList());
            assertEquals("rank", metadata.getSqlApi("PREDICT").getFunctionName());
            assertEquals(Set.of("predict", "health"), metadata.getSqlApiList().stream()
                    .map(SqlApi::getName).collect(Collectors.toSet()));
            assertEquals(List.of("predict"), metadata.getSqlApiListByFunctionName("RANK").stream()
                    .map(SqlApi::getName).toList());

            assertThrows(PersistenceException.class,
                    () -> metadata.insertSqlFunction(SqlFunction.create("Rank", List.of("SELECT 2"))));
            assertEquals(function.getSqlList(), metadata.getSqlFunction("rank").getSqlList());

            metadata.deleteSqlApi("PREDICT");
            metadata.deleteSqlFunction("RANK");
            assertNull(metadata.getSqlApi("predict"));
            assertNull(metadata.getSqlFunction("rank"));
            assertEquals("health_check", metadata.getSqlApi("health").getFunctionName());
        }
    }

    @Test
    void scopesCheckpointPagesAndServiceLookupsAndDeletesToTheRequestedResource() throws Exception {
        try (var database = new DbStoreTestDatabase()) {
            database.loadDeploymentSchema();
            var metadata = new MetadataAccess(null, database.store, null);
            String modelDdl = "CREATE MODEL rank (score FLOAT)";
            metadata.insertModel(Model.create("Rank", modelDdl));
            assertEquals(modelDdl, metadata.getModel("RANK").getDdl());
            assertEquals(List.of("rank"), metadata.getModelList().stream().map(Model::getName).toList());

            metadata.insertCheckpoint(checkpoint("Rank", "V1", modelDdl, 10));
            metadata.insertCheckpoint(checkpoint("Rank", "V2", modelDdl, 20));
            metadata.insertCheckpoint(checkpoint("Other", "V1", modelDdl, 30));
            assertEquals(2, metadata.getCheckpointCountByModelName("RANK"));
            assertEquals(Set.of("v1", "v2"), metadata.getCheckpointListByModelName("rank").stream()
                    .map(Checkpoint::getCheckpointName).collect(Collectors.toSet()));
            var newest = metadata.getCheckpointListByModelNamePaged("RANK", 0, 0).getFirst();
            assertEquals("v2", newest.getCheckpointName());
            assertEquals(modelDdl, newest.getModelDdl());
            assertEquals(Consts.CHECKPOINT_STATUS_CREATED, newest.getStatus());
            assertEquals("v1", metadata.getCheckpointListByModelNamePaged("rank", 2, 1).getFirst().getCheckpointName());
            assertTrue(metadata.getCheckpointListByModelNamePaged("rank", 3, 1).isEmpty());

            metadata.insertService(service("rank-v1", "Rank", "V1", modelDdl));
            metadata.insertService(service("rank-v2", "Rank", "V2", modelDdl));
            metadata.insertService(service("other-v1", "Other", "V1", modelDdl));
            assertEquals("http://rank-v1:8080", metadata.getService("RANK-V1").getUrl());
            assertEquals(Set.of("rank-v1", "rank-v2", "other-v1"), metadata.getServiceList().stream()
                    .map(Service::getName).collect(Collectors.toSet()));
            assertEquals(Set.of("rank-v1", "rank-v2"), metadata.getServiceListByModelName("RANK").stream()
                    .map(Service::getName).collect(Collectors.toSet()));
            assertEquals(List.of("rank-v1"), metadata.getServiceListByCheckpoint("RANK", "V1").stream()
                    .map(Service::getName).toList());

            metadata.deleteService("RANK-V1");
            metadata.deleteCheckpoint("RANK", "V1");
            assertTrue(metadata.getServiceListByCheckpoint("rank", "v1").isEmpty());
            assertNull(metadata.getCheckpoint("rank", "v1"));
            assertEquals(1, metadata.getCheckpointCountByModelName("rank"));

            metadata.deleteCheckpointByModelName("RANK");
            metadata.deleteModel("RANK");
            assertNull(metadata.getModel("rank"));
            assertEquals(0, metadata.getCheckpointCountByModelName("rank"));
            assertEquals("v1", metadata.getCheckpoint("other", "v1").getCheckpointName());
            assertEquals("v2", metadata.getService("rank-v2").getCheckpointName());
        }
    }

    private static Checkpoint checkpoint(String model, String checkpoint, String modelDdl, long createdAt) {
        var entry = new Checkpoint();
        entry.setModelName(model);
        entry.setCheckpointName(checkpoint);
        entry.setModelDdl(modelDdl);
        entry.setDdl("TRAIN MODEL " + model + " CHECKPOINT='" + checkpoint + "'");
        entry.setYaml("kind: Job");
        entry.setCheckpointType("train");
        entry.setStatus(Consts.CHECKPOINT_STATUS_CREATED);
        entry.setCreatedAt(createdAt);
        entry.setUpdatedAt(createdAt);
        return entry;
    }

    private static Service service(String name, String model, String checkpoint, String modelDdl) {
        var service = new Service();
        service.setName(name);
        service.setModelName(model);
        service.setCheckpointName(checkpoint);
        service.setModelDdl(modelDdl);
        service.setDdl("CREATE SERVICE `" + name + "` ON MODEL " + model + " CHECKPOINT='" + checkpoint + "'");
        service.setYaml("kind: Service");
        service.setUrl("http://" + name + ":8080");
        return service;
    }
}
