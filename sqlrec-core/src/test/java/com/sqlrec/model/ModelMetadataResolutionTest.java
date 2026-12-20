package com.sqlrec.model;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.model.ModelController;
import com.sqlrec.common.model.ModelExportConf;
import com.sqlrec.common.model.ModelTrainConf;
import com.sqlrec.common.model.ServiceConf;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.k8s.K8sManager;
import com.sqlrec.k8s.K8sYamlUtils;
import com.sqlrec.sql.parser.SqlCreateService;
import com.sqlrec.sql.parser.SqlExportModel;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.sql.parser.SqlTrainModel;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Table;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ModelMetadataResolutionTest {
    @Test
    void trainingResolvesSnapshotPathsAndPartitionsWithOneLookupPerEntity() throws Exception {
        try (Fixture f = new Fixture()) {
            f.checkpoint("v1", "/models/rank/history", Consts.CHECKPOINT_STATUS_FAILED);
            f.checkpoint("base", "/archive/rank", Consts.CHECKPOINT_STATUS_SUCCEEDED);
            when(f.db.hdfsPathExists("/archive/rank/base")).thenReturn(true);
            when(f.db.getPartitionPaths("features", "samples", ""))
                    .thenReturn(List.of("hdfs:///warehouse/samples"));
            var statement = (SqlTrainModel) SqlRecSqlParser.parse(
                    "TRAIN MODEL `rank` CHECKPOINT='v1' ON samples FROM 'base'");

            ModelManager.trainModel(statement, "features");

            ArgumentCaptor<ModelTrainConf> config = ArgumentCaptor.forClass(ModelTrainConf.class);
            verify(f.controller).genModelTrainK8sYaml(any(), config.capture());
            assertEquals("/models/rank/history/v1", config.getValue().getModelDir());
            assertEquals("/archive/rank/base", config.getValue().getBaseModelDir());
            assertEquals(List.of("hdfs:///warehouse/samples/*"), config.getValue().getTrainDataPaths());
            verify(f.db).getModel("rank");
            verify(f.db).getCheckpoint("rank", "v1");
            verify(f.db).getCheckpoint("rank", "base");
            verify(f.db).getPartitionPaths("features", "samples", "");
        }
    }

    @Test
    void trainingRejectsAnInvalidSourceBeforeReplacingTheTargetAttempt() throws Exception {
        var statement = (SqlTrainModel) SqlRecSqlParser.parse("TRAIN MODEL `rank` CHECKPOINT='v1' FROM 'base'");
        try (Fixture f = new Fixture()) {
            f.checkpoint("v1", "/models/rank", Consts.CHECKPOINT_STATUS_FAILED).setYaml("old-job");
            assertTrue(assertThrows(IllegalArgumentException.class, () -> ModelManager.trainModel(statement, "default"))
                    .getMessage().contains("not found: base"));

            Checkpoint source = f.checkpoint("base", "/archive/rank", Consts.CHECKPOINT_STATUS_FAILED);
            assertTrue(assertThrows(IllegalArgumentException.class, () -> ModelManager.trainModel(statement, "default"))
                    .getMessage().contains("must be succeeded"));

            source.setStatus(Consts.CHECKPOINT_STATUS_SUCCEEDED);
            source.setCheckpointType(Consts.CHECKPOINT_TYPE_EXPORT);
            assertTrue(assertThrows(IllegalArgumentException.class, () -> ModelManager.trainModel(statement, "default"))
                    .getMessage().contains("must be an origin checkpoint"));

            source.setCheckpointType(Consts.CHECKPOINT_TYPE_ORIGIN);
            assertTrue(assertThrows(IllegalArgumentException.class, () -> ModelManager.trainModel(statement, "default"))
                    .getMessage().contains("directory not found: /archive/rank/base"));

            verify(f.controller, never()).genModelTrainK8sYaml(any(), any());
            verify(f.db, never()).insertCheckpoint(any());
            verify(f.db, never()).upsertCheckpoint(any());
            f.k8s.verifyNoInteractions();
        }
    }

    @Test
    void trainingRefreshesAnUnfinishedSourceCheckpointBeforeUsingIt() throws Exception {
        try (Fixture f = new Fixture()) {
            Checkpoint source = f.checkpoint("base", "/archive/rank", Consts.CHECKPOINT_STATUS_CREATED);
            source.setYaml("source-job");
            when(f.db.hdfsPathExists("/archive/rank/base")).thenReturn(true);
            var statement = (SqlTrainModel) SqlRecSqlParser.parse("TRAIN MODEL `rank` CHECKPOINT='v1' FROM 'base'");
            f.k8s.when(() -> K8sManager.checkJobsStatusDetailFromYaml("source-job"))
                    .thenReturn(new K8sManager.JobStatus(K8sManager.JobState.RUNNING, null),
                            new K8sManager.JobStatus(K8sManager.JobState.SUCCEEDED, null));
            when(f.db.completeCheckpoint(source, Consts.CHECKPOINT_STATUS_SUCCEEDED)).thenAnswer(call -> {
                source.setStatus(Consts.CHECKPOINT_STATUS_SUCCEEDED);
                return true;
            });

            assertTrue(assertThrows(IllegalArgumentException.class, () -> ModelManager.trainModel(statement, "default"))
                    .getMessage().contains("must be succeeded"));
            verify(f.controller, never()).genModelTrainK8sYaml(any(), any());
            ModelManager.trainModel(statement, "default");
            verify(f.db).completeCheckpoint(source, Consts.CHECKPOINT_STATUS_SUCCEEDED);
            verify(f.controller).genModelTrainK8sYaml(any(), any());
        }
    }

    @Test
    void trainingWhereSelectsHivePartitionsAndRejectsRowPredicates() throws Exception {
        try (Fixture f = new Fixture()) {
            Table table = new Table();
            table.setPartitionKeys(List.of(new FieldSchema("dt", "string", ""), new FieldSchema("region", "string", "")));
            when(f.db.getTable("features", "samples")).thenReturn(table);
            String filter = "dt >= '2026-11-01' AND region = '华东'";
            when(f.db.getPartitionPaths("features", "samples", filter))
                    .thenReturn(List.of("hdfs:///warehouse/samples/dt=2026-11-01/region=华东"));
            String sql = "TRAIN MODEL `rank` CHECKPOINT='v1' ON `features`.`samples` WHERE ";
            ModelManager.trainModel((SqlTrainModel) SqlRecSqlParser.parse(
                    sql + "`dt` >= '2026-11-01' AND region = '华东'"), "default");
            ArgumentCaptor<ModelTrainConf> config = ArgumentCaptor.forClass(ModelTrainConf.class);
            verify(f.controller).genModelTrainK8sYaml(any(), config.capture());
            assertEquals(List.of("hdfs:///warehouse/samples/dt=2026-11-01/region=华东/*"), config.getValue().getTrainDataPaths());

            for (String condition : List.of("price > 10", "LOWER(dt) = 'today'", "dt = 'x' IS TRUE")) {
                var invalid = (SqlTrainModel) SqlRecSqlParser.parse(sql + condition);
                assertTrue(assertThrows(IllegalArgumentException.class, () -> ModelManager.trainModel(invalid, "default"))
                        .getMessage().contains("WHERE"));
            }
            verify(f.db).getPartitionPaths(any(), any(), any());

            var noMatch = (SqlTrainModel) SqlRecSqlParser.parse(sql + "dt = '1900-01-01'");
            assertTrue(assertThrows(IllegalArgumentException.class, () -> ModelManager.trainModel(noMatch, "default"))
                    .getMessage().contains("No training data partitions found"));
            verify(f.controller, times(1)).genModelTrainK8sYaml(any(), any());
        }
    }

    @Test
    void newTrainingCheckpointUsesTheCurrentModelPath() throws Exception {
        try (Fixture f = new Fixture()) {
            ModelManager.trainModel((SqlTrainModel) SqlRecSqlParser.parse(
                    "TRAIN MODEL `rank` CHECKPOINT='new/nested'"), "default");

            ArgumentCaptor<ModelTrainConf> config = ArgumentCaptor.forClass(ModelTrainConf.class);
            verify(f.controller).genModelTrainK8sYaml(any(), config.capture());
            assertEquals("/models/rank/new/nested", config.getValue().getModelDir());
            assertEquals(List.of(), config.getValue().getTrainDataPaths());
            verify(f.db).getModel("rank");
            verify(f.db).getCheckpoint("rank", "new/nested");
            verify(f.db, never()).getPartitionPaths(any(), any(), any());
        }
    }

    @Test
    void exportUsesTheSourceSnapshotWithoutReadingItTwice() throws Exception {
        try (Fixture f = new Fixture()) {
            f.checkpoint("v1", "/archive/rank", Consts.CHECKPOINT_STATUS_SUCCEEDED);
            ModelManager.exportModel((SqlExportModel) SqlRecSqlParser.parse(
                    "EXPORT MODEL `rank` CHECKPOINT='v1'"), "default");

            ArgumentCaptor<ModelExportConf> config = ArgumentCaptor.forClass(ModelExportConf.class);
            verify(f.controller).genModelExportK8sYaml(any(), config.capture());
            assertEquals("/archive/rank/v1", config.getValue().getBaseModelDir());
            verify(f.db).getModel("rank");
            verify(f.db).getCheckpoint("rank", "v1");
        }
    }

    @Test
    void exportWhereSelectsHivePartitionsAndRejectsRowPredicates() throws Exception {
        try (Fixture f = new Fixture()) {
            f.checkpoint("v1", "/archive/rank", Consts.CHECKPOINT_STATUS_SUCCEEDED);
            Table table = new Table();
            table.setPartitionKeys(List.of(new FieldSchema("status", "string", "")));
            when(f.db.getTable("features", "samples")).thenReturn(table);
            when(f.db.getPartitionPaths("features", "samples", "status = 'valid'"))
                    .thenReturn(List.of("hdfs:///warehouse/samples/status=valid"));
            String sql = "EXPORT MODEL `rank` CHECKPOINT='v1' ON samples WHERE ";
            var statement = (SqlExportModel) SqlRecSqlParser.parse(sql + "status = 'valid'");

            ModelManager.exportModel(statement, "features");

            ArgumentCaptor<ModelExportConf> config = ArgumentCaptor.forClass(ModelExportConf.class);
            verify(f.controller).genModelExportK8sYaml(any(), config.capture());
            assertEquals(List.of("hdfs:///warehouse/samples/status=valid/*"), config.getValue().getTrainDataPaths());

            var invalid = (SqlExportModel) SqlRecSqlParser.parse(sql + "price > 10");
            assertTrue(assertThrows(IllegalArgumentException.class, () -> ModelManager.exportModel(invalid, "features"))
                    .getMessage().contains("Hive partition columns"));
            verify(f.db).getPartitionPaths(any(), any(), any());
        }
    }

    @Test
    void serviceCreationResolvesCheckpointAndLookupUsesSavedSnapshot() throws Exception {
        try (Fixture f = new Fixture()) {
            Checkpoint checkpoint = f.checkpoint("v1", "/archive/rank", Consts.CHECKPOINT_STATUS_SUCCEEDED);
            AtomicReference<Service> saved = new AtomicReference<>();
            doAnswer(call -> { saved.set(call.getArgument(0)); return null; }).when(f.db).upsertService(any());
            when(f.db.getService("rank-service")).thenAnswer(call -> saved.get());

            ServiceManager.createService(f.serviceStatement());

            ArgumentCaptor<ServiceConf> config = ArgumentCaptor.forClass(ServiceConf.class);
            verify(f.controller).getServiceUrl(any(), config.capture());
            assertEquals("/archive/rank/v1", config.getValue().getModelCheckpointDir());
            assertEquals("/models/rank", config.getValue().getModelConfig().getPath());
            assertEquals("5000", config.getValue().getParams().get("connect_timeout_ms"));
            assertEquals("9000", config.getValue().getParams().get("read_timeout_ms"));
            assertEquals(checkpoint.getModelDdl(), saved.get().getModelDdl());
            verify(f.db).getModel("rank");
            verify(f.db).getCheckpoint("rank", "v1");

            clearInvocations(f.db);
            ServiceConf cached = ServiceManager.getServiceConfig("rank-service");
            assertEquals("/archive/rank", cached.getModelConfig().getPath());
            assertEquals(saved.get().getUrl(), cached.getUrl());
            assertEquals("5000", cached.getParams().get("connect_timeout_ms"));
            assertEquals("9000", cached.getParams().get("read_timeout_ms"));
            verify(f.db).getService("rank-service");
            verify(f.db, never()).getCheckpoint(any(), any());
            verify(f.db, never()).getModel(any());
        }
    }

    @Test
    void fileServiceLoadingUsesTheSuppliedMetadata() throws Exception {
        try (Fixture f = new Fixture()) {
            f.checkpoint("v1", "/archive/rank", Consts.CHECKPOINT_STATUS_FAILED);
            f.metadata.when(MetadataAccessFactory::getInstance).thenThrow(new AssertionError("global metadata lookup"));

            Service service = ServiceManager.loadServiceDefinition(f.serviceStatement(), f.db);

            assertEquals("rank-service", service.getName());
            assertEquals("", service.getYaml());
            assertEquals("http://rank-service/predict", service.getUrl());
            assertEquals(f.modelDdl("/models/rank"), service.getModelDdl());
            f.metadata.verifyNoInteractions();
            verify(f.db).getModel("rank");
            verify(f.db).getCheckpoint("rank", "v1");
            verify(f.db).upsertService(service);
            verify(f.controller, never()).validateServiceCheckpointType(any());
            verify(f.controller, never()).getServiceK8sYaml(any(), any());
            f.k8s.verifyNoInteractions();
        }
    }

    private static final class Fixture implements AutoCloseable {
        final MetadataAccess db = mock(MetadataAccess.class);
        final ModelController controller = mock(ModelController.class);
        final MockedStatic<MetadataAccessFactory> metadata = mockStatic(MetadataAccessFactory.class);
        final MockedStatic<ModelControllerFactory> controllers = mockStatic(ModelControllerFactory.class);
        final MockedStatic<K8sYamlUtils> yaml = mockStatic(K8sYamlUtils.class, CALLS_REAL_METHODS);
        final MockedStatic<K8sManager> k8s = mockStatic(K8sManager.class);

        Fixture() throws Exception {
            Model model = new Model();
            model.setDdl(modelDdl("/models/rank"));
            when(db.getModel("rank")).thenReturn(model);
            metadata.when(MetadataAccessFactory::getInstance).thenReturn(db);
            controllers.when(() -> ModelControllerFactory.getRequiredModelController(any())).thenReturn(controller);
            when(controller.resolveParams(any(), any())).thenCallRealMethod();
            when(controller.genModelTrainK8sYaml(any(), any())).thenReturn("");
            when(controller.genModelExportK8sYaml(any(), any())).thenReturn("");
            when(controller.getExportCheckpoints(any())).thenReturn(List.of("export"));
            when(controller.getServiceUrl(any(), any())).thenReturn("http://rank-service/predict");
            when(controller.getServiceK8sYaml(any(), any())).thenReturn("");
            yaml.when(() -> K8sYamlUtils.injectPodConfig(anyString(), any())).thenAnswer(call -> call.getArgument(0));
            ServiceManager.invalidateCache();
        }

        Checkpoint checkpoint(String name, String path, String status) {
            Checkpoint checkpoint = new Checkpoint();
            checkpoint.setModelName("rank");
            checkpoint.setCheckpointName(name);
            checkpoint.setModelDdl(modelDdl(path));
            checkpoint.setCheckpointType(Consts.CHECKPOINT_TYPE_ORIGIN);
            checkpoint.setStatus(status);
            when(db.getCheckpoint("rank", name)).thenReturn(checkpoint);
            return checkpoint;
        }

        SqlCreateService serviceStatement() throws Exception {
            return (SqlCreateService) SqlRecSqlParser.parse(
                    "CREATE SERVICE `rank-service` ON MODEL `rank` CHECKPOINT='v1' WITH ('read_timeout_ms'='9000')");
        }

        private String modelDdl(String path) {
            return "CREATE MODEL `rank` (x FLOAT) WITH ('MODEL_PATH'='" + path
                    + "', 'connect_timeout_ms'='5000', 'read_timeout_ms'='6000')";
        }

        @Override
        public void close() {
            ServiceManager.invalidateCache();
            k8s.close();
            yaml.close();
            controllers.close();
            metadata.close();
        }
    }
}
