package com.sqlrec.k8s;

import com.sqlrec.common.internal.utils.SilenceLoggers;
import io.fabric8.kubernetes.api.model.APIResourceListBuilder;
import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.api.model.PodListBuilder;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.DeletionPropagation;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentStatusBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentList;
import io.fabric8.kubernetes.client.dsl.AppsAPIGroupDSL;
import io.fabric8.kubernetes.client.dsl.RollableScalableResource;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import io.fabric8.kubernetes.api.model.batch.v1.JobBuilder;
import io.fabric8.kubernetes.api.model.batch.v1.JobList;
import io.fabric8.kubernetes.api.model.batch.v1.JobStatusBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.GracePeriodConfigurable;
import io.fabric8.kubernetes.client.dsl.Deletable;
import io.fabric8.kubernetes.client.dsl.BatchAPIGroupDSL;
import io.fabric8.kubernetes.client.dsl.FilterWatchListDeletable;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.NonNamespaceOperation;
import io.fabric8.kubernetes.client.dsl.NamespaceableResource;
import io.fabric8.kubernetes.client.dsl.PodResource;
import io.fabric8.kubernetes.client.dsl.Resource;
import io.fabric8.kubernetes.client.dsl.ScalableResource;
import io.fabric8.kubernetes.client.dsl.V1BatchAPIGroupDSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.InputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import org.mockito.InOrder;

/**
 * Mock unit tests for K8sManager.
 * Injects a mock KubernetesClient via setKubernetesClientForTest.
 * Since fabric8's fluent API chain is hard to mock step by step, this test focuses on:
 * 1. Boundary conditions (empty / null input) should return without touching the client;
 * 2. Verifying the injection point works: non-empty input causes the mockClient to be used.
 */
@ExtendWith(MockitoExtension.class)
public class K8sManagerUnitTest {

    @Mock
    private KubernetesClient mockClient;

    @BeforeEach
    public void setUp() {
        // Inject mock client to avoid triggering real KubernetesClient creation
        K8sManager.setKubernetesClientForTest(mockClient);
    }

    @AfterEach
    public void tearDown() {
        // Clean up cached client to avoid polluting other tests
        K8sManager.resetClient();
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    public void testLateFailureFromAReplacedClientDoesNotCloseItsReplacement() {
        String yaml = "apiVersion: batch/v1\nkind: Job\nmetadata: {name: train, namespace: test}\n";
        for (String action : List.of("apply", "validate", "delete", "deleteAndWait", "job", "deployment")) {
            KubernetesClient failing = mock(KubernetesClient.class);
            KubernetesClient replacement = mock(KubernetesClient.class);
            K8sManager.setKubernetesClientForTest(failing);
            org.mockito.stubbing.Answer<Object> lateFailure = call -> {
                // Another request recovered the shared client before this request reported its failure.
                K8sManager.setKubernetesClientForTest(replacement);
                throw new RuntimeException(new IOException("old connection failed"));
            };
            switch (action) {
                case "apply", "validate" -> doAnswer(lateFailure).when(failing).load(any(InputStream.class));
                case "delete", "deleteAndWait" -> doAnswer(lateFailure).when(failing).resource(any(HasMetadata.class));
                case "deployment" -> doAnswer(lateFailure).when(failing).apps();
                default -> doAnswer(lateFailure).when(failing).batch();
            }
            Runnable request = switch (action) {
                case "apply" -> () -> K8sManager.applyYaml(yaml);
                case "validate" -> () -> K8sManager.validateYaml(yaml);
                case "delete" -> () -> K8sManager.deleteYaml(yaml);
                case "deleteAndWait" -> () -> K8sManager.deleteYamlAndWait(yaml);
                case "job" -> () -> K8sManager.checkJobsStatusDetailFromYaml(yaml);
                default -> () -> assertFalse(K8sManager.isDeploymentReadyFromYaml(
                        "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: serve, namespace: test}\n"));
            };
            if (action.equals("deployment")) request.run();
            else assertThrows(RuntimeException.class, request::run);
            assertSame(replacement, K8sManager.kubernetesClient, action);
            verify(replacement, never()).close();
            verify(failing).close();
        }
    }

    @Test
    public void testApplyYamlEmpty() {
        // Empty string and null should return immediately without calling the client
        K8sManager.applyYaml("");
        K8sManager.applyYaml(null);
        assertEquals("", K8sManager.validateYaml(""));
        assertNull(K8sManager.validateYaml(null));

        verifyNoInteractions(mockClient);
    }

    @Test
    @SuppressWarnings("unchecked")
    @SilenceLoggers(K8sManager.class)
    void validationPreservesApiRejectionDetails() {
        io.fabric8.kubernetes.client.dsl.NamespaceListVisitFromServerGetDeleteRecreateWaitApplicable<HasMetadata> loaded =
                mock(io.fabric8.kubernetes.client.dsl.NamespaceListVisitFromServerGetDeleteRecreateWaitApplicable.class);
        io.fabric8.kubernetes.client.dsl.ListVisitFromServerWritable<HasMetadata> dryRun =
                mock(io.fabric8.kubernetes.client.dsl.ListVisitFromServerWritable.class);
        when(mockClient.load(any(InputStream.class))).thenReturn(loaded);
        when(loaded.dryRun(true)).thenReturn(dryRun);
        String yaml = "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: train\n";

        KubernetesClientException rejection = new KubernetesClientException("spec.template.spec: invalid", 422, null);
        when(dryRun.serverSideApply()).thenThrow(rejection);
        RuntimeException failure = assertThrows(RuntimeException.class, () -> K8sManager.validateYaml(yaml));
        assertSame(rejection, failure.getCause());
        assertTrue(failure.getMessage().contains("Failed to validate YAML"));
        assertTrue(failure.getMessage().contains("spec.template.spec: invalid"));
        verify(mockClient, never()).close();
    }

    @Test
    public void testDeleteYamlEmpty() {
        // Empty string and null should return immediately without calling the client
        K8sManager.deleteYaml("");
        K8sManager.deleteYaml(null);

        verifyNoInteractions(mockClient);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDeleteYamlAndWaitDeletesJobBeforeConfigMap() {
        NamespaceableResource<HasMetadata> jobHandle = mock(NamespaceableResource.class);
        NamespaceableResource<HasMetadata> configHandle = mock(NamespaceableResource.class);
        GracePeriodConfigurable<? extends Deletable> foregroundDeletion = mock(GracePeriodConfigurable.class);
        when(mockClient.resource(any(HasMetadata.class))).thenAnswer(invocation ->
                "Job".equals(((HasMetadata) invocation.getArgument(0)).getKind())
                        ? jobHandle : configHandle);
        // A user may already have deleted the Job; Fabric8 returns an empty result for 404.
        doReturn(foregroundDeletion).when(jobHandle).withPropagationPolicy(DeletionPropagation.FOREGROUND);
        when(foregroundDeletion.delete()).thenReturn(List.of());
        when(jobHandle.informOnCondition(any())).thenReturn(CompletableFuture.completedFuture(List.of()));
        when(configHandle.informOnCondition(any())).thenReturn(CompletableFuture.completedFuture(List.of()));

        K8sManager.deleteYamlAndWait("apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: test}\n"
                + "---\napiVersion: batch/v1\nkind: Job\nmetadata: {name: train, namespace: test}\n");

        InOrder order = inOrder(jobHandle, foregroundDeletion, configHandle);
        order.verify(jobHandle).withPropagationPolicy(DeletionPropagation.FOREGROUND);
        order.verify(foregroundDeletion).delete();
        order.verify(jobHandle).informOnCondition(any());
        order.verify(configHandle).delete();
        order.verify(configHandle).informOnCondition(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void deleteAndWaitAcceptsAnAlreadyAbsentResource() {
        NamespaceableResource<HasMetadata> resource = mock(NamespaceableResource.class);
        when(mockClient.resource(any(HasMetadata.class))).thenReturn(resource);
        when(resource.delete()).thenThrow(new KubernetesClientException("not found", 404, null),
                new KubernetesClientException("deletion forbidden", 403, null));
        when(resource.get()).thenReturn(null);
        String yaml = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: test}\n";

        assertDoesNotThrow(() -> K8sManager.deleteYamlAndWait(yaml));
        assertDoesNotThrow(() -> K8sManager.deleteYamlAndWait(yaml));
        verify(resource, never()).informOnCondition(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDeletionWaitPreservesInterruption() {
        NamespaceableResource<HasMetadata> resource = mock(NamespaceableResource.class);
        var deletion = new CompletableFuture<List<HasMetadata>>();
        when(mockClient.resource(any(HasMetadata.class))).thenReturn(resource);
        when(resource.informOnCondition(any())).thenAnswer(call -> {
            Thread.currentThread().interrupt();
            return deletion;
        });

        try {
            RuntimeException error = assertThrows(RuntimeException.class, () -> K8sManager.deleteYamlAndWait(
                    "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: test}\n"));
            assertInstanceOf(InterruptedException.class, error.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(deletion.isCancelled());
            verify(mockClient, never()).close();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void interruptionDuringDeleteStopsBeforeStartingTheWatch() {
        NamespaceableResource<HasMetadata> resource = mock(NamespaceableResource.class);
        when(mockClient.resource(any(HasMetadata.class))).thenReturn(resource);
        var interruption = new KubernetesClientException("interrupted", new InterruptedException());
        when(resource.delete()).thenAnswer(call -> {
            Thread.currentThread().interrupt();
            throw interruption;
        });

        try {
            var error = assertThrows(RuntimeException.class, () -> K8sManager.deleteYamlAndWait(
                    "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: test}\n"));
            assertSame(interruption, error.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
            verify(resource, never()).informOnCondition(any());
            verify(mockClient, never()).close();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    @SuppressWarnings("unchecked")
    void deletionTimeoutCancelsOnlyTheResourceWatch() throws Exception {
        NamespaceableResource<HasMetadata> resource = mock(NamespaceableResource.class);
        CompletableFuture<List<HasMetadata>> deletion = mock(CompletableFuture.class);
        when(mockClient.resource(any(HasMetadata.class))).thenReturn(resource);
        when(resource.informOnCondition(any())).thenReturn(deletion);
        when(deletion.get(60, TimeUnit.SECONDS)).thenThrow(new TimeoutException());

        RuntimeException error = assertThrows(RuntimeException.class, () -> K8sManager.deleteYamlAndWait(
                "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: test}\n"));

        assertTrue(error.getMessage().contains("Timed out after 60s waiting for deletion of ConfigMap cfg"));
        verify(deletion).cancel(false);
        verify(mockClient, never()).close();
    }

    @Test
    public void testSlowClientCloseDoesNotBlockReplacementOrDiscardTheNewClient() throws Exception {
        CountDownLatch closing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(call -> {
            closing.countDown();
            assertTrue(release.await(15, TimeUnit.SECONDS));
            return null;
        }).when(mockClient).close();
        KubernetesClient replacement = mock(KubernetesClient.class);
        var resetting = CompletableFuture.runAsync(K8sManager::resetClient);
        CompletableFuture<Void> installing = null;
        try {
            assertTrue(closing.await(5, TimeUnit.SECONDS));
            installing = CompletableFuture.runAsync(() -> K8sManager.setKubernetesClientForTest(replacement));
            installing.get(5, TimeUnit.SECONDS);
            assertSame(replacement, K8sManager.kubernetesClient);
        } finally {
            release.countDown();
            resetting.get(5, TimeUnit.SECONDS);
            if (installing != null) installing.get(5, TimeUnit.SECONDS);
        }
        assertSame(replacement, K8sManager.kubernetesClient);
    }

    @Test
    public void testCheckJobsStatusFromYamlEmpty() {
        // Empty input means no Job to check; should return "succeeded" without calling the client
        assertEquals(K8sManager.JobState.SUCCEEDED, K8sManager.checkJobsStatusDetailFromYaml("").state());
        assertEquals(K8sManager.JobState.SUCCEEDED, K8sManager.checkJobsStatusDetailFromYaml(null).state());

        verifyNoInteractions(mockClient);
    }

    @Test
    public void testIsDeploymentReadyFromYamlEmpty() {
        // Empty input means no Deployment to check; should return true without calling the client
        assertTrue(K8sManager.isDeploymentReadyFromYaml(""));
        assertTrue(K8sManager.isDeploymentReadyFromYaml(null));

        verifyNoInteractions(mockClient);
    }

    @Test
    void unnamedWorkloadsCannotBeReportedAsComplete() {
        String job = "apiVersion: batch/v1\nkind: Job\nmetadata: {}\n";
        String deployment = "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: ''}\n";

        assertEquals("Missing metadata.name for Job", assertThrows(IllegalArgumentException.class,
                () -> K8sManager.checkJobsStatusDetailFromYaml(job)).getMessage());
        assertEquals("Missing metadata.name for Job", assertThrows(CompletionException.class,
                () -> K8sManager.watchJobsFromYaml(job).join()).getCause().getMessage());
        assertEquals("Missing metadata.name for Deployment", assertThrows(IllegalArgumentException.class,
                () -> K8sManager.isDeploymentReadyFromYaml(deployment)).getMessage());
        verifyNoInteractions(mockClient);
    }

    @Test
    void resourceWithoutMetadataReportsItsMissingName() {
        Job job = new Job();
        job.setMetadata(null);
        assertEquals("Missing metadata.name for Job", assertThrows(IllegalArgumentException.class,
                () -> K8sManager.requireResourceNamespace(job)).getMessage());
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    void missingStoredNamespaceRejectsLookupsAndPreventsPartialCleanup() {
        String job = "apiVersion: batch/v1\nkind: Job\nmetadata: {name: train}\n";
        String deployment = "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: serve, namespace: ''}\n";
        String batch = """
                apiVersion: v1
                kind: ConfigMap
                metadata: {name: cfg, namespace: test}
                ---
                apiVersion: v1
                kind: Namespace
                metadata: {name: test}
                ---
                """ + job;
        String missingJobNamespace = "Missing metadata.namespace for Job train";

        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> K8sManager.checkJobsStatusDetailFromYaml(job)).getMessage().contains(missingJobNamespace));
        assertTrue(assertThrows(CompletionException.class,
                () -> K8sManager.watchJobsFromYaml(job).join()).getCause().getMessage().contains(missingJobNamespace));
        assertTrue(assertThrows(IllegalArgumentException.class,
                () -> K8sManager.isDeploymentReadyFromYaml(deployment)).getMessage()
                .contains("Missing metadata.namespace for Deployment serve"));
        assertTrue(assertThrows(RuntimeException.class,
                () -> K8sManager.deleteYaml(batch)).getMessage().contains(missingJobNamespace));
        assertTrue(assertThrows(RuntimeException.class,
                () -> K8sManager.deleteYamlAndWait(batch)).getMessage().contains(missingJobNamespace));
        verifyNoInteractions(mockClient);
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    void ambiguousCustomResourcePreventsAnyDeletionInTheBatch() {
        String yaml = """
                apiVersion: v1
                kind: List
                items:
                - apiVersion: batch/v1
                  kind: Job
                  metadata: {name: train, namespace: test}
                - apiVersion: review.example/v1
                  kind: WorkItem
                  metadata: {name: work}
                """;
        when(mockClient.getApiResources("review.example/v1"))
                .thenReturn(new APIResourceListBuilder()
                        .addNewResource().withName("workitems").withKind("WorkItem").withNamespaced(true).endResource()
                        .build())
                .thenReturn(null);

        assertTrue(assertThrows(RuntimeException.class, () -> K8sManager.deleteYamlAndWait(yaml))
                .getMessage().contains("Missing metadata.namespace for WorkItem work"));
        assertTrue(assertThrows(RuntimeException.class, () -> K8sManager.deleteYamlAndWait(yaml))
                .getMessage().contains("Cannot determine scope for review.example/v1 WorkItem"));
        verify(mockClient, never()).resource(any(HasMetadata.class));
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    public void testApplyYamlUsesInjectedClient() {
        // Non-empty YAML will call client.load(...).dryRun(false).serverSideApply().
        // The fluent chain is not stubbed, so mock's load() returns null,
        // then dryRun() throws NPE which applyYaml catches and wraps as RuntimeException.
        // The main purpose is to verify the mockClient is actually used (injection point works).
        RuntimeException ex = assertThrows(RuntimeException.class,
                () -> K8sManager.applyYaml("apiVersion: v1\nkind: ConfigMap"));

        assertTrue(ex.getMessage().contains("Failed to apply YAML"));
        // Verify the injected mockClient was called
        verify(mockClient).load(any(InputStream.class));
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    public void testDeploymentReadinessPreservesDefaultCountsAndCriteria() {
        var resource = deploymentResource("workloads");
        var deployment = new DeploymentBuilder().withNewMetadata().withName("serve").withGeneration(2L).endMetadata()
                .withNewSpec().withReplicas(1).endSpec().withNewStatus()
                .withReadyReplicas(1).withUpdatedReplicas(1).endStatus().build();
        when(resource.get()).thenReturn(deployment);
        String yaml = "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: serve, namespace: workloads}\n";

        assertFalse(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.getStatus().setObservedGeneration(1L);
        assertFalse(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.getStatus().setObservedGeneration(2L);
        // Available replicas are diagnostic only.
        assertTrue(K8sManager.isDeploymentReadyFromYaml(yaml));
        var metadata = deployment.getMetadata();
        deployment.setMetadata(null);
        assertTrue(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.setMetadata(metadata);
        deployment.getSpec().setReplicas(null);
        // An omitted replica count defaults to one without unboxing null.
        assertTrue(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.getStatus().setReadyReplicas(0);
        assertFalse(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.getStatus().setReadyReplicas(1);
        deployment.setSpec(null);
        assertTrue(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.setSpec(new DeploymentBuilder().withNewSpec().withReplicas(1).endSpec().build().getSpec());
        deployment.getStatus().setUnavailableReplicas(1);
        assertFalse(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.getStatus().setUnavailableReplicas(null);
        deployment.getStatus().setUpdatedReplicas(0);
        assertFalse(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.getStatus().setUpdatedReplicas(1);
        deployment.getStatus().setReadyReplicas(null);
        assertFalse(K8sManager.isDeploymentReadyFromYaml(yaml));

        deployment.getSpec().setReplicas(0);
        deployment.setStatus(new DeploymentStatusBuilder().withObservedGeneration(2L).build());
        assertTrue(K8sManager.isDeploymentReadyFromYaml(yaml));
        deployment.setStatus(null);
        assertFalse(K8sManager.isDeploymentReadyFromYaml(yaml));
        when(resource.get()).thenReturn(null);
        assertFalse(K8sManager.isDeploymentReadyFromYaml(yaml));
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    public void testDeploymentTransportFailureResetsClientAndReturnsNotReady() {
        when(deploymentResource("default").get())
                .thenThrow(new RuntimeException(new IOException("connection reset")));

        assertFalse(K8sManager.isDeploymentReadyFromYaml(
                "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: serve, namespace: default}\n"));

        verify(mockClient).close();
        assertNull(K8sManager.kubernetesClient);
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    public void testJobTransportFailureResetsClientAndReportsUnknownStatus() {
        when(jobResource("workloads").get())
                .thenThrow(new RuntimeException(new IOException("connection reset")));

        IllegalStateException failure = assertThrows(IllegalStateException.class,
                () -> K8sManager.checkJobsStatusDetailFromYaml(
                        "apiVersion: batch/v1\nkind: Job\nmetadata: {name: train, namespace: workloads}\n"));
        assertTrue(failure.getMessage().contains("Cannot determine Job status: workloads/train"));

        verify(mockClient).close();
        assertNull(K8sManager.kubernetesClient);
    }

    @Test
    void onlyUnresolvedJobsNeedAPodLookup() {
        var job = new JobBuilder().withNewStatus().withActive(1).withReady(0).endStatus().build();
        assertNull(K8sManager.knownJobStatus(job, "train", "test"));
        job.getStatus().setReady(1);
        assertEquals(K8sManager.JobState.RUNNING, K8sManager.knownJobStatus(job, "train", "test").state());
        job.getStatus().setSucceeded(1);
        assertEquals(K8sManager.JobState.SUCCEEDED, K8sManager.knownJobStatus(job, "train", "test").state());
    }

    @Test
    public void testImagePullFailureIncludesContainerReasonAndMessage() {
        Pod pod = new PodBuilder().withNewStatus()
                .addNewInitContainerStatus().withName("init")
                    .withNewState().withNewWaiting().withReason("ImagePullBackOff")
                        .withMessage("manifest not found").endWaiting().endState()
                .endInitContainerStatus()
                .endStatus().build();

        assertEquals("container init is waiting: ImagePullBackOff (manifest not found)",
                K8sManager.imagePullFailure(pod));
        assertNull(K8sManager.imagePullFailure(new PodBuilder().build()));
    }

    @Test
    void jobPodFailureHandlesMissingOwnershipAndMissingJobUid() {
        Pod pod = new PodBuilder().withNewStatus().addNewContainerStatus().withName("trainer")
                .withNewState().withNewWaiting().withReason("ErrImagePull").endWaiting().endState()
                .endContainerStatus().endStatus().build();
        pod.setMetadata(null);
        Pod withoutOwner = new PodBuilder(pod).withNewMetadata().withName("unowned").endMetadata().build();
        withoutOwner.getMetadata().setOwnerReferences(null);

        assertNull(K8sManager.jobPodImagePullFailure(Arrays.asList(null, pod, withoutOwner), "test", "train", "uid"));
        assertTrue(K8sManager.jobPodImagePullFailure(List.of(pod), "test", "train", null)
                .contains("Pod unknown: container trainer is waiting: ErrImagePull"));
    }

    @SuppressWarnings("unchecked")
    private RollableScalableResource<Deployment> deploymentResource(String namespace) {
        AppsAPIGroupDSL apps = mock(AppsAPIGroupDSL.class);
        MixedOperation<Deployment, DeploymentList, RollableScalableResource<Deployment>> deployments =
                mock(MixedOperation.class);
        NonNamespaceOperation<Deployment, DeploymentList, RollableScalableResource<Deployment>> namespaced =
                mock(NonNamespaceOperation.class);
        RollableScalableResource<Deployment> resource = mock(RollableScalableResource.class);
        when(mockClient.apps()).thenReturn(apps);
        when(apps.deployments()).thenReturn(deployments);
        when(deployments.inNamespace(namespace)).thenReturn(namespaced);
        when(namespaced.withName("serve")).thenReturn(resource);
        return resource;
    }

    @SuppressWarnings("unchecked")
    private ScalableResource<Job> jobResource(String namespace) {
        BatchAPIGroupDSL batch = mock(BatchAPIGroupDSL.class);
        V1BatchAPIGroupDSL v1 = mock(V1BatchAPIGroupDSL.class);
        MixedOperation<Job, JobList, ScalableResource<Job>> jobs = mock(MixedOperation.class);
        NonNamespaceOperation<Job, JobList, ScalableResource<Job>> namespaced = mock(NonNamespaceOperation.class);
        ScalableResource<Job> resource = mock(ScalableResource.class);
        when(mockClient.batch()).thenReturn(batch);
        when(batch.v1()).thenReturn(v1);
        when(v1.jobs()).thenReturn(jobs);
        when(jobs.inNamespace(namespace)).thenReturn(namespaced);
        when(namespaced.withName("train")).thenReturn(resource);
        return resource;
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    @SuppressWarnings("unchecked")
    public void testPendingJobWithErrImagePullIsFailed() {
        KubernetesClient client = mock(KubernetesClient.class);
        K8sManager.setKubernetesClientForTest(client);
        BatchAPIGroupDSL batch = mock(BatchAPIGroupDSL.class);
        V1BatchAPIGroupDSL v1 = mock(V1BatchAPIGroupDSL.class);
        MixedOperation<Job, JobList, ScalableResource<Job>> jobs = mock(MixedOperation.class);
        NonNamespaceOperation<Job, JobList, ScalableResource<Job>> namespacedJobs = mock(NonNamespaceOperation.class);
        ScalableResource<Job> namedJob = mock(ScalableResource.class);
        MixedOperation<Pod, PodList, PodResource> pods = mock(MixedOperation.class);
        NonNamespaceOperation<Pod, PodList, PodResource> namespacedPods = mock(NonNamespaceOperation.class);
        FilterWatchListDeletable<Pod, PodList, PodResource> selectedPods = mock(FilterWatchListDeletable.class);
        Job job = new JobBuilder().withNewMetadata().withName("train").withNamespace("sqlrec").withUid("job-uid")
                .endMetadata().withNewSpec().withNewSelector()
                .addToMatchLabels("app", "trainer")
                .endSelector().endSpec().build();
        Pod pod = new PodBuilder().withNewMetadata().withName("train-abc").addToLabels("app", "trainer")
                .addNewOwnerReference().withUid("job-uid").endOwnerReference().endMetadata()
                .withNewStatus().addNewContainerStatus().withName("trainer")
                    .withNewState().withNewWaiting().withReason("ErrImagePull")
                        .withMessage("pull access denied").endWaiting().endState()
                .endContainerStatus().endStatus().build();
        Pod oldPod = new PodBuilder(pod).editMetadata().withName("train-old")
                .withOwnerReferences(new OwnerReferenceBuilder().withUid("previous-job-uid").build())
                .endMetadata().build();
        when(client.batch()).thenReturn(batch);
        when(batch.v1()).thenReturn(v1);
        when(v1.jobs()).thenReturn(jobs);
        when(jobs.inNamespace("sqlrec")).thenReturn(namespacedJobs);
        when(namespacedJobs.withName("train")).thenReturn(namedJob);
        when(namedJob.get()).thenReturn(job);
        when(client.pods()).thenReturn(pods);
        when(pods.inNamespace("sqlrec")).thenReturn(namespacedPods);
        when(namespacedPods.withLabels(Map.of("app", "trainer"))).thenReturn(selectedPods);
        String yaml = "apiVersion: batch/v1\nkind: Job\nmetadata:\n  name: train\n  namespace: sqlrec\n";
        when(selectedPods.list()).thenReturn(new PodListBuilder().addToItems(oldPod).build());
        assertEquals(K8sManager.JobState.RUNNING, K8sManager.checkJobsStatusDetailFromYaml(yaml).state());

        when(selectedPods.list()).thenReturn(new PodListBuilder().addToItems(oldPod, pod).build());
        K8sManager.JobStatus status = K8sManager.checkJobsStatusDetailFromYaml(yaml);

        assertEquals(K8sManager.JobState.FAILED, status.state());
        assertTrue(status.detail().contains("Pod train-abc"));
        assertTrue(status.detail().contains("ErrImagePull"));
        assertTrue(status.detail().contains("pull access denied"));

        when(selectedPods.list()).thenReturn(new PodListBuilder().build());
        job.setStatus(new JobStatusBuilder().withFailed(1).build());
        assertEquals(K8sManager.JobState.RUNNING, K8sManager.checkJobsStatusDetailFromYaml(yaml).state());

        job.setStatus(new JobStatusBuilder().withFailed(1).withSucceeded(1).addNewCondition()
                .withType("Failed").withStatus("True").withMessage("BackoffLimitExceeded")
                .endCondition().build());
        K8sManager.JobStatus failedJob = K8sManager.checkJobsStatusDetailFromYaml(yaml);
        assertEquals(K8sManager.JobState.FAILED, failedJob.state());
        assertTrue(failedJob.detail().contains("BackoffLimitExceeded"));

        job.setStatus(new JobStatusBuilder().withSucceeded(1).build());
        assertEquals(K8sManager.JobState.SUCCEEDED, K8sManager.checkJobsStatusDetailFromYaml(yaml).state());

        job.setStatus(new JobStatusBuilder().withActive(1).withReady(1).build());
        clearInvocations(pods);
        assertEquals(K8sManager.JobState.RUNNING, K8sManager.checkJobsStatusDetailFromYaml(yaml).state());
        verifyNoInteractions(pods);

        // A new Pending Pod makes active > ready, so image-pull detection resumes.
        job.setStatus(new JobStatusBuilder().withActive(2).withReady(1).build());
        when(selectedPods.list()).thenReturn(new PodListBuilder().addToItems(pod).build());
        assertEquals(K8sManager.JobState.FAILED, K8sManager.checkJobsStatusDetailFromYaml(yaml).state());

        when(namedJob.get()).thenReturn(null);
        K8sManager.JobStatus missingJob = K8sManager.checkJobsStatusDetailFromYaml(yaml);
        assertEquals(K8sManager.JobState.FAILED, missingJob.state());
        assertTrue(missingJob.detail().contains("Job not found"));
    }
    @Test
    @SilenceLoggers(K8sManager.class)
    @SuppressWarnings("unchecked")
    void businessDeletionFailureIsReportedButAlreadyDeletedResourcesAreAccepted() {
        NamespaceableResource<HasMetadata> resource = mock(NamespaceableResource.class);
        Resource<HasMetadata> handle = mock(Resource.class);
        when(mockClient.resource(any(HasMetadata.class))).thenReturn(resource);
        when(resource.inNamespace("workloads")).thenReturn(handle);
        KubernetesClientException forbidden = new KubernetesClientException("forbidden", 403, null);
        KubernetesClientException conflict = new KubernetesClientException("conflict", 409, null);
        when(handle.delete()).thenThrow(
                forbidden,
                new KubernetesClientException("forbidden", 403, null),
                new KubernetesClientException("not found", 404, null),
                conflict).thenReturn(List.of());
        when(handle.get()).thenReturn(new ConfigMap()).thenReturn(null);
        String yaml = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: workloads}\n";

        assertSame(forbidden, assertThrows(RuntimeException.class, () -> K8sManager.deleteYaml(yaml))
                .getCause().getCause());
        assertDoesNotThrow(() -> K8sManager.deleteYaml(yaml));
        assertDoesNotThrow(() -> K8sManager.deleteYaml(yaml));
        assertSame(conflict, assertThrows(RuntimeException.class, () -> K8sManager.deleteYaml(yaml))
                .getCause().getCause());
        assertDoesNotThrow(() -> K8sManager.deleteYaml(yaml));
        verify(handle, times(5)).delete();
        verify(handle, times(2)).get();
    }

    @Test
    @SilenceLoggers(K8sManager.class)
    @SuppressWarnings("unchecked")
    void failedExistenceCheckPreservesTheDeletionRejection() {
        NamespaceableResource<HasMetadata> resource = mock(NamespaceableResource.class);
        Resource<HasMetadata> handle = mock(Resource.class);
        when(mockClient.resource(any(HasMetadata.class))).thenReturn(resource);
        when(resource.inNamespace("test")).thenReturn(handle);
        var deletion = new KubernetesClientException("delete forbidden", 403, null);
        var lookup = new KubernetesClientException("get forbidden", 403, null);
        when(handle.delete()).thenThrow(deletion);
        when(handle.get()).thenThrow(lookup, deletion);
        String yaml = "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg, namespace: test}\n";

        var error = assertThrows(RuntimeException.class, () -> K8sManager.deleteYaml(yaml));
        assertSame(deletion, error.getCause().getCause());
        assertEquals(List.of(lookup), List.of(deletion.getSuppressed()));
        assertSame(deletion, assertThrows(RuntimeException.class, () -> K8sManager.deleteYaml(yaml))
                .getCause().getCause());
        assertEquals(List.of(lookup), List.of(deletion.getSuppressed()));
    }

}
