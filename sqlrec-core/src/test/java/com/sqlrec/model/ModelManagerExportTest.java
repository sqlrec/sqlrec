package com.sqlrec.model;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.model.CheckpointInfo;
import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.model.ModelExportConf;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.k8s.K8sManager;
import com.sqlrec.k8s.K8sYamlUtils;
import com.sqlrec.sql.parser.SqlExportModel;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ModelManagerExportTest {
    @Test
    void submissionFailureMarksAllExportOutputsFailed() throws Exception {
        try (ExportFixture f = new ExportFixture()) {
            RuntimeException failure = new RuntimeException("submit failed");
            f.k8s.when(() -> K8sManager.applyYaml("injected-yaml")).thenThrow(failure);

            assertSame(failure, assertThrows(RuntimeException.class, f::export));
            assertEquals(2, f.inserted.size());
            for (Checkpoint checkpoint : f.inserted) {
                assertEquals(Consts.CHECKPOINT_STATUS_FAILED, checkpoint.getStatus());
                assertEquals("injected-yaml", checkpoint.getYaml());
                verify(f.db).completeCheckpoint(checkpoint, Consts.CHECKPOINT_STATUS_FAILED);
            }
        }
    }

    @Test
    void repeatedExportsUseTheSameJobId() throws Exception {
        try (ExportFixture f = new ExportFixture()) {
            f.checkpoint("export_a", Consts.CHECKPOINT_STATUS_FAILED);
            f.export();
            String previous = f.export.getId();
            f.export();
            assertEquals(K8sYamlUtils.checkpointJobId("export", "rank", "source"), previous);
            assertEquals(previous, f.export.getId());
        }
    }

    @Test
    void reusesRunningExportButStillChecksEveryRequestedCheckpoint() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            Checkpoint running = fixture.checkpoint("export_a", Consts.CHECKPOINT_STATUS_CREATED);
            running.setYaml("running-job");
            Checkpoint missingYaml = fixture.checkpoint("export_b", Consts.CHECKPOINT_STATUS_CREATED);
            fixture.k8s.when(() -> K8sManager.checkJobsStatusDetailFromYaml("running-job"))
                    .thenReturn(new K8sManager.JobStatus(K8sManager.JobState.RUNNING, null));

            List<CheckpointInfo> result = fixture.export();

            assertEquals(1, result.size());
            assertEquals("export_a", result.get(0).getCheckpointName());
            assertEquals(Consts.CHECKPOINT_STATUS_FAILED, missingYaml.getStatus());
            verify(fixture.db).completeCheckpoint(missingYaml, Consts.CHECKPOINT_STATUS_FAILED);
            assertTrue(fixture.events.isEmpty(), "Reusing an export must not delete, create or submit resources");
            verify(fixture.controller, never()).getExportCleanPath(any());
            verify(fixture.db, never()).deleteCheckpoint(any(), any());
            fixture.k8s.verify(() -> K8sManager.applyYaml(any()), never());
        }
    }

    @Test
    void validatesAfterStoppingTheOldJobAndBeforeReplacingExports() throws Exception {
        for (String status : List.of(Consts.CHECKPOINT_STATUS_FAILED, Consts.CHECKPOINT_STATUS_SUCCEEDED)) {
            try (ExportFixture fixture = new ExportFixture()) {
                fixture.checkpoint("export_a", status).setYaml("old-job");
                fixture.k8s.when(() -> K8sManager.validateYaml("injected-yaml")).thenAnswer(call -> {
                    fixture.events.add("validate");
                    return "namespace-bound-yaml";
                });
                fixture.k8s.when(() -> K8sManager.applyYaml("namespace-bound-yaml")).thenAnswer(call -> {
                    fixture.events.add("apply");
                    return null;
                });

                List<CheckpointInfo> result = fixture.export();

                assertEquals(List.of("export_a", "export_b"),
                        result.stream().map(CheckpointInfo::getCheckpointName).toList());
                assertEquals(List.of(
                        "generate", "stop:old-job", "validate", "remove:/models/rank/export_a", "delete:export_a",
                        "remove:/models/rank/export",
                        "insert:export_a", "insert:export_b", "apply"), fixture.events);
                assertEquals(2, fixture.inserted.size());
                for (Checkpoint checkpoint : fixture.inserted) {
                    assertEquals("rank", checkpoint.getModelName());
                    assertEquals("namespace-bound-yaml", checkpoint.getYaml());
                    assertEquals(Consts.CHECKPOINT_TYPE_EXPORT, checkpoint.getCheckpointType());
                    assertEquals(Consts.CHECKPOINT_STATUS_CREATED, checkpoint.getStatus());
                }
            }
        }
    }

    @Test
    void apiValidationFailurePreservesExportsAndTheirFiles() throws Exception {
        try (ExportFixture f = new ExportFixture()) {
            Checkpoint old = f.checkpoint("export_a", Consts.CHECKPOINT_STATUS_SUCCEEDED);
            old.setYaml("old-job");
            RuntimeException failure = new RuntimeException("Failed to validate YAML: admission denied");
            f.k8s.when(() -> K8sManager.validateYaml("injected-yaml")).thenThrow(failure);

            assertSame(failure, assertThrows(RuntimeException.class, f::export));
            assertEquals(Consts.CHECKPOINT_STATUS_SUCCEEDED, old.getStatus());
            assertTrue(f.inserted.isEmpty());
            verify(f.db, never()).insertCheckpoint(any());
            verify(f.db, never()).upsertCheckpoint(any());
            verify(f.db, never()).deleteCheckpoint(any(), any());
            verify(f.db, never()).hdfsDeletePath(any());
            f.k8s.verify(() -> K8sManager.deleteYamlAndWait("old-job"));
            f.k8s.verify(() -> K8sManager.applyYaml(any()), never());
        }
    }

    @Test
    void reconciledSucceededJobIsStoppedBeforeReplacingExportData() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            Checkpoint old = fixture.checkpoint("export_a", Consts.CHECKPOINT_STATUS_CREATED);
            old.setYaml("injected-yaml");
            fixture.k8s.when(() -> K8sManager.checkJobsStatusDetailFromYaml("injected-yaml"))
                    .thenReturn(new K8sManager.JobStatus(K8sManager.JobState.SUCCEEDED, null));
            CheckpointCompletion.refresh(fixture.db, old);
            assertEquals(Consts.CHECKPOINT_STATUS_SUCCEEDED, old.getStatus());

            fixture.export();

            assertEquals(List.of("generate", "stop:injected-yaml",
                    "remove:/models/rank/export_a", "delete:export_a", "remove:/models/rank/export",
                    "insert:export_a", "insert:export_b", "apply"), fixture.events);
            assertEquals(old.getYaml(), fixture.inserted.getFirst().getYaml());
            fixture.k8s.verify(() -> K8sManager.deleteYamlAndWait("injected-yaml"), times(1));
        }
    }

    @Test
    void oldJobCleanupFailurePreservesAllExportDataAndMetadata() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            fixture.checkpoint("export_a", Consts.CHECKPOINT_STATUS_SUCCEEDED).setYaml("old-job-a");
            fixture.checkpoint("export_b", Consts.CHECKPOINT_STATUS_SUCCEEDED).setYaml("old-job-b");
            RuntimeException failure = new RuntimeException("old Job still terminating");
            fixture.k8s.when(() -> K8sManager.deleteYamlAndWait("old-job-b")).thenThrow(failure);

            assertSame(failure, assertThrows(RuntimeException.class, fixture::export));

            fixture.k8s.verify(() -> K8sManager.deleteYamlAndWait("old-job-a"));
            verify(fixture.db, never()).hdfsDeletePath(any());
            verify(fixture.db, never()).deleteCheckpoint(any(), any());
            verify(fixture.db, never()).insertCheckpoint(any());
            fixture.k8s.verify(() -> K8sManager.validateYaml(any()), never());
            fixture.k8s.verify(() -> K8sManager.applyYaml(any()), never());
        }
    }

    @Test
    void cleanupFailureStopsGenerationPersistenceAndSubmission() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            RuntimeException failure = new RuntimeException("cleanup failed");
            doThrow(failure).when(fixture.db).hdfsDeletePath("/models/rank/export");

            assertSame(failure, assertThrows(RuntimeException.class, fixture::export));
            verify(fixture.controller).genModelExportK8sYaml(any(), any());
            verify(fixture.db, never()).insertCheckpoint(any());
            fixture.k8s.verify(() -> K8sManager.applyYaml(any()), never());
        }
    }

    @Test
    void laterReferencedExportPreventsAnyEarlierDeletion() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            fixture.checkpoint("export_a", Consts.CHECKPOINT_STATUS_SUCCEEDED).setYaml("old-job");
            fixture.checkpoint("export_b", Consts.CHECKPOINT_STATUS_SUCCEEDED).setYaml("old-job");
            com.sqlrec.entity.Service service = new com.sqlrec.entity.Service();
            service.setName("live-serving");
            when(fixture.db.getServiceListByCheckpoint("rank", "export_b")).thenReturn(List.of(service));
            assertThrows(IllegalArgumentException.class, fixture::export);
            verify(fixture.db, never()).hdfsDeletePath(any());
            verify(fixture.db, never()).deleteCheckpoint(any(), any());
            verify(fixture.db, never()).insertCheckpoint(any());
            fixture.k8s.verifyNoInteractions();
        }
    }

    @Test
    void laterUnsafeExportCheckpointPreventsAnyEarlierDeletion() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            for (String name : List.of("export_a", "export_b")) {
                Checkpoint old = fixture.checkpoint(name, Consts.CHECKPOINT_STATUS_FAILED);
                old.setYaml("old-job");
                if (name.equals("export_b")) old.setCheckpointName(".");
            }
            assertThrows(IllegalArgumentException.class, fixture::export);
            verify(fixture.db, never()).hdfsDeletePath(any());
            verify(fixture.db, never()).deleteCheckpoint(any(), any());
            fixture.k8s.verifyNoInteractions();
        }
    }

    @Test
    void originExportTargetsAreRejectedBeforeAnyJobChecksOrChanges() throws Exception {
        for (String status : List.of(Consts.CHECKPOINT_STATUS_CREATED,
                Consts.CHECKPOINT_STATUS_SUCCEEDED, Consts.CHECKPOINT_STATUS_FAILED)) {
            try (ExportFixture fixture = new ExportFixture()) {
                fixture.checkpoint("export_a", Consts.CHECKPOINT_STATUS_CREATED).setYaml("running-job");
                fixture.checkpoint("export_b", status).setCheckpointType(Consts.CHECKPOINT_TYPE_ORIGIN);
                var error = assertThrows(IllegalArgumentException.class, fixture::export);
                assertTrue(error.getMessage().contains("not an export checkpoint"));
                assertTrue(fixture.events.isEmpty());
                verify(fixture.db, never()).upsertCheckpoint(any());
                fixture.k8s.verifyNoInteractions();
            }
        }
    }

    @Test
    void unregisteredExportPathIsRejectedBeforeCheckingRunningJobs() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            fixture.checkpoint("export_a", Consts.CHECKPOINT_STATUS_CREATED).setYaml("running-job");
            when(fixture.db.hdfsPathExists("/models/rank/export_b")).thenReturn(true);

            var error = assertThrows(IllegalArgumentException.class, fixture::export);

            assertTrue(error.getMessage().contains("/models/rank/export_b"));
            assertTrue(fixture.events.isEmpty());
            verify(fixture.db, never()).upsertCheckpoint(any());
            verify(fixture.db, never()).insertCheckpoint(any());
            verify(fixture.db, never()).deleteCheckpoint(any(), any());
            verify(fixture.db, never()).hdfsDeletePath(any());
            fixture.k8s.verifyNoInteractions();
        }
    }

    @Test
    void firstDssmExportRejectsAnUnregisteredSharedDirectory() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            when(fixture.controller.getExportCheckpoints(fixture.export))
                    .thenReturn(List.of("source_export/item", "source_export/user"));
            when(fixture.controller.getExportCleanPath(fixture.export)).thenReturn("/models/rank/source_export");
            when(fixture.db.hdfsPathExists("/models/rank/source_export")).thenReturn(true);

            var error = assertThrows(IllegalArgumentException.class, fixture::export);

            assertTrue(error.getMessage().contains("/models/rank/source_export"));
            assertTrue(fixture.events.isEmpty());
            verify(fixture.db, never()).insertCheckpoint(any());
            verify(fixture.db, never()).deleteCheckpoint(any(), any());
            verify(fixture.db, never()).hdfsDeletePath(any());
            fixture.k8s.verifyNoInteractions();
        }
    }

    @Test
    void exportStorageCheckFailurePreservesExistingOutputs() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            fixture.checkpoint("export_a", Consts.CHECKPOINT_STATUS_SUCCEEDED).setYaml("old-job");
            RuntimeException failure = new RuntimeException("storage unavailable");
            when(fixture.db.hdfsPathExists("/models/rank/export_b")).thenThrow(failure);

            assertSame(failure, assertThrows(RuntimeException.class, fixture::export));

            assertTrue(fixture.events.isEmpty());
            verify(fixture.db, never()).insertCheckpoint(any());
            verify(fixture.db, never()).deleteCheckpoint(any(), any());
            verify(fixture.db, never()).hdfsDeletePath(any());
            fixture.k8s.verifyNoInteractions();
        }
    }

    @Test
    void dssmOutputsCanBeReplacedTogetherUnderTheirSharedDirectory() throws Exception {
        try (ExportFixture fixture = new ExportFixture()) {
            List<String> outputs = List.of("source_export/item", "source_export/user");
            when(fixture.controller.getExportCheckpoints(fixture.export)).thenReturn(outputs);
            when(fixture.controller.getExportCleanPath(fixture.export)).thenReturn("/models/rank/source_export");
            fixture.checkpoint(outputs.get(0), Consts.CHECKPOINT_STATUS_SUCCEEDED).setYaml("shared-job");
            fixture.checkpoint(outputs.get(1), Consts.CHECKPOINT_STATUS_FAILED).setYaml("shared-job");
            when(fixture.db.hdfsPathExists(anyString())).thenReturn(true);
            assertEquals(outputs, fixture.export().stream().map(CheckpointInfo::getCheckpointName).toList());
            fixture.k8s.verify(() -> K8sManager.deleteYamlAndWait("shared-job"), times(1));
            assertEquals("stop:shared-job", fixture.events.get(1));
            verify(fixture.db).hdfsDeletePath("/models/rank/source_export/item");
            verify(fixture.db).hdfsDeletePath("/models/rank/source_export/user");
            verify(fixture.db).hdfsDeletePath("/models/rank/source_export");
            assertEquals(2, fixture.inserted.size());
            verify(fixture.db, never()).hdfsPathExists(anyString());
        }
    }

    private static final class ExportFixture extends ModelJobTestFixture {
        private final SqlExportModel statement = mock(SqlExportModel.class);
        private final List<String> events = new ArrayList<>();
        private final List<Checkpoint> inserted = new ArrayList<>();
        private final ModelExportConf export = new ModelExportConf();
        private ExportFixture() throws Exception {
            ModelConf model = new ModelConf();
            model.setPath("/models/rank");
            export.setModelName("rank");
            export.setCheckpointName("source");
            export.setParams(Map.of());
            export.setId(K8sYamlUtils.checkpointJobId("export", "rank", "source"));

            stubModel("rank", model);
            converter.when(() -> ModelEntityConverter.convertToModelExportConf(statement))
                    .thenReturn(export);
            checkpoint("source", Consts.CHECKPOINT_STATUS_SUCCEEDED);
            when(controller.getExportCheckpoints(export)).thenReturn(List.of("export_a", "export_b"));
            when(controller.getExportCleanPath(export)).thenReturn("/models/rank/export");
            when(controller.genModelExportK8sYaml(model, export)).thenAnswer(invocation -> {
                events.add("generate");
                return "generated-yaml";
            });
            yaml.when(() -> K8sYamlUtils.injectPodConfig("generated-yaml", export.getParams()))
                    .thenReturn("injected-yaml");
            doAnswer(invocation -> {
                events.add("remove:" + invocation.getArgument(0));
                return null;
            }).when(db).hdfsDeletePath(any());
            doAnswer(invocation -> {
                events.add("delete:" + invocation.getArgument(1));
                return null;
            }).when(db).deleteCheckpoint(any(), any());
            doAnswer(invocation -> {
                Checkpoint checkpoint = invocation.getArgument(0);
                inserted.add(checkpoint);
                events.add("insert:" + checkpoint.getCheckpointName());
                return null;
            }).when(db).insertCheckpoint(any());
            k8s.when(() -> K8sManager.applyYaml("injected-yaml")).thenAnswer(invocation -> {
                events.add("apply");
                return null;
            });
            k8s.when(() -> K8sManager.deleteYamlAndWait(any())).thenAnswer(invocation -> {
                events.add("stop:" + invocation.getArgument(0));
                return null;
            });
        }

        private Checkpoint checkpoint(String name, String status) {
            Checkpoint checkpoint = new Checkpoint();
            checkpoint.setModelName("rank");
            checkpoint.setCheckpointName(name);
            checkpoint.setStatus(status);
            checkpoint.setCheckpointType(name.equals("source") ? Consts.CHECKPOINT_TYPE_ORIGIN : Consts.CHECKPOINT_TYPE_EXPORT);
            checkpoint.setModelDdl(MODEL_DDL);
            converter.when(() -> ModelEntityConverter.getModelCheckpointPath(checkpoint)).thenCallRealMethod();
            when(db.getCheckpoint("rank", name)).thenReturn(checkpoint);
            return checkpoint;
        }

        private List<CheckpointInfo> export() throws Exception {
            return ModelManager.exportModel(statement, "default");
        }

    }
    @Test
    void failedOrRunningSourceIsRejectedBeforeCleanupOrSubmission() throws Exception {
        for (String status : List.of(Consts.CHECKPOINT_STATUS_FAILED, Consts.CHECKPOINT_STATUS_CREATED)) {
            try (ExportFixture fixture = new ExportFixture()) {
                fixture.checkpoint("source", status);
                assertThrows(IllegalArgumentException.class, fixture::export);
                assertTrue(fixture.events.isEmpty());
                verify(fixture.db, never()).hdfsDeletePath(any());
            }
        }
    }

    @Test
    void reconcilesUnfinishedSourceBeforeExporting() throws Exception {
        for (K8sManager.JobState actual : K8sManager.JobState.values()) {
            try (ExportFixture fixture = new ExportFixture()) {
                Checkpoint source = fixture.checkpoint("source", Consts.CHECKPOINT_STATUS_CREATED);
                source.setYaml("shared-source-job");
                fixture.k8s.when(() -> K8sManager.checkJobsStatusDetailFromYaml(source.getYaml()))
                        .thenReturn(new K8sManager.JobStatus(actual, null));

                if (actual == K8sManager.JobState.SUCCEEDED) {
                    assertEquals(2, fixture.export().size());
                } else {
                    assertThrows(IllegalArgumentException.class, fixture::export);
                    assertTrue(fixture.events.isEmpty());
                }
                String expectedStatus = switch (actual) {
                    case RUNNING -> Consts.CHECKPOINT_STATUS_CREATED;
                    case SUCCEEDED -> Consts.CHECKPOINT_STATUS_SUCCEEDED;
                    case FAILED -> Consts.CHECKPOINT_STATUS_FAILED;
                };
                assertEquals(expectedStatus, source.getStatus());
                verify(fixture.db, times(actual == K8sManager.JobState.RUNNING ? 0 : 1))
                        .completeCheckpoint(eq(source), anyString());
                fixture.k8s.verify(() -> K8sManager.deleteYaml("shared-source-job"), never());
            }
        }
    }

    @Test
    void configurationGenerationFailurePreservesExistingExports() throws Exception {
        for (String status : List.of(Consts.CHECKPOINT_STATUS_FAILED, Consts.CHECKPOINT_STATUS_SUCCEEDED)) {
            try (ExportFixture fixture = new ExportFixture()) {
                fixture.checkpoint("export_a", status);
                when(fixture.controller.genModelExportK8sYaml(any(), any())).thenThrow(new IllegalArgumentException("bad config"));
                assertThrows(IllegalArgumentException.class, fixture::export);
                verify(fixture.db, never()).deleteCheckpoint(any(), any());
                verify(fixture.db, never()).hdfsDeletePath(any());
                fixture.k8s.verify(() -> K8sManager.applyYaml(any()), never());
            }
        }
    }

}
