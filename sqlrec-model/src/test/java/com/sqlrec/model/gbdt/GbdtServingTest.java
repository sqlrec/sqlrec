package com.sqlrec.model.gbdt;

import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.model.ModelController;
import com.sqlrec.common.model.ServiceConf;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.sqlrec.model.ModelTestSupport.preparedServiceYaml;
import static org.junit.jupiter.api.Assertions.*;

class GbdtServingTest {
    @Test
    void allBackendsRenderCompleteServingResourcesWithInheritedSettings() {
        for (ModelController controller : List.of(new LightGBMModel(), new XGBoostModel(), new CatBoostModel())) {
            ModelConf model = new ModelConf();
            Map<String, String> params = Map.of("image", "custom/gbdt", "version", "v2",
                    "pod_memory", "8Gi", "pod_cpu_cores", "4", "replicas", "2", "NAMESPACE", "model-ns");
            model.setParams(params);
            ServiceConf service = service(Map.of());
            String server = controller instanceof CatBoostModel ? "catboost_server" : "onnx_server";
            assertEquals(expectedServingYaml(server, "v2", 2, "4", "8Gi"),
                    preparedServiceYaml(controller, model, service), controller.getModelName());
            assertEquals(params, model.getParams());
            assertEquals(params, service.getParams());
            assertEquals("http://gbdt-serving-test.model-ns.svc.cluster.local:80/predict",
                    controller.getServiceUrl(model, service));
        }
    }

    @Test
    void serviceSettingsOverrideModelSettings() {
        ModelConf model = new ModelConf();
        model.setParams(Map.of("image", "custom/gbdt", "version", "v2", "pod_memory", "8Gi", "replicas", "2", "NAMESPACE", "model-ns"));
        ServiceConf service = service(Map.of("version", "v3", "pod_memory", "16Gi", "replicas", "3", "NAMESPACE", "service-ns"));
        LightGBMModel controller = new LightGBMModel();
        assertEquals(expectedServingYaml("onnx_server", "v3", 3, "1", "16Gi"),
                preparedServiceYaml(controller, model, service));
        assertEquals("http://gbdt-serving-test.service-ns.svc.cluster.local:80/predict",
                controller.getServiceUrl(model, service));
    }

    private static ServiceConf service(Map<String, String> params) {
        ServiceConf service = new ServiceConf();
        service.setId("gbdt-serving-test");
        service.setModelCheckpointDir("hdfs://namenode/models/v1_export");
        service.setParams(params);
        return service;
    }

    private static String expectedServingYaml(String server, String version, int replicas, String cpu, String memory) {
        return """
                ---
                apiVersion: "apps/v1"
                kind: "Deployment"
                metadata:
                  name: "gbdt-serving-test"
                spec:
                  replicas: %d
                  selector:
                    matchLabels:
                      app: "gbdt-serving-test"
                  template:
                    metadata:
                      labels:
                        app: "gbdt-serving-test"
                    spec:
                      containers:
                      - command:
                        - "bash"
                        - "-c"
                        - |
                          #!/bin/bash
                          set -ex

                          LOCAL_CACHE_DIR=${LOCAL_CACHE_DIR:-/tmp/gbdt_model_cache}
                          rm -rf "$LOCAL_CACHE_DIR"
                          ${HADOOP_HOME}/bin/hadoop fs -get 'hdfs://namenode/models/v1_export' "$LOCAL_CACHE_DIR"

                          exec /app/%s "$LOCAL_CACHE_DIR" 80
                        image: "custom/gbdt:%s"
                        name: "gbdt-service"
                        ports:
                        - containerPort: 80
                          name: "http"
                        readinessProbe:
                          httpGet:
                            path: "/health"
                            port: 80
                          periodSeconds: 5
                          timeoutSeconds: 5
                        resources:
                          requests:
                            cpu: "%s"
                            memory: "%s"
                        startupProbe:
                          failureThreshold: 120
                          httpGet:
                            path: "/health"
                            port: 80
                          periodSeconds: 5
                          timeoutSeconds: 5
                ---
                apiVersion: "v1"
                kind: "Service"
                metadata:
                  name: "gbdt-serving-test"
                spec:
                  ports:
                  - name: "server"
                    port: 80
                    targetPort: 80
                  selector:
                    app: "gbdt-serving-test"
                """.formatted(replicas, server, version, cpu, memory);
    }
}
