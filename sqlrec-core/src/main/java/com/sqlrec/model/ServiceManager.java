package com.sqlrec.model;

import com.github.benmanes.caffeine.cache.LoadingCache;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.model.ModelController;
import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.model.ServiceConf;
import com.sqlrec.common.utils.ResourceNames;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.entity.Checkpoint;
import com.sqlrec.entity.Model;
import com.sqlrec.entity.Service;
import com.sqlrec.k8s.K8sManager;
import com.sqlrec.k8s.K8sYamlUtils;
import com.sqlrec.sql.parser.SqlCreateService;
import com.sqlrec.sql.parser.SqlUnparseUtils;
import com.sqlrec.utils.CacheUtils;
import org.apache.commons.lang3.StringUtils;

import java.time.Duration;
import java.util.Optional;

public class ServiceManager {
    private enum BuildMode {
        DEFINITION,
        DEPLOYMENT
    }

    private static final LoadingCache<String, Optional<ServiceConf>> serviceConfigCache =
            CacheUtils.createRefreshCache(
                    Duration.ofSeconds(SqlRecConfigs.SCHEMA_CACHE_EXPIRE.getValue()),
                    serviceName -> {
                        try {
                            MetadataAccess db = MetadataAccessFactory.getInstance();
                            Service service = db.getService(serviceName);
                            if (service == null) {
                                return Optional.empty();
                            }
                            return Optional.of(loadServiceConfig(db, service));
                        } catch (Exception e) {
                            throw new RuntimeException(
                                    "Failed to get service config for service: " + serviceName,
                                    e
                            );
                        }
                    }
            );

    private static ServiceConf loadServiceConfig(MetadataAccess db, Service service) throws Exception {
        ServiceConf config = ModelEntityConverter.convertToServiceConfig(service);
        if (config.getCheckpointName() != null) {
            Checkpoint checkpoint = db.getCheckpoint(config.getModelName(), config.getCheckpointName());
            ModelConf model = config.getModelConfig();
            if (checkpoint == null) {
                Model currentModel = ModelManager.getRequiredModel(db, config.getModelName());
                model = ModelEntityConverter.convertToModel(currentModel.getDdl());
            }
            config.setModelCheckpointDir(ModelManager.checkpointPath(model, checkpoint, config.getCheckpointName()));
        }
        return config;
    }

    public static void invalidateCache() {
        serviceConfigCache.invalidateAll();
    }

    public static ServiceConf getServiceConfig(String serviceName) {
        return serviceConfigCache.get(ResourceNames.normalize(serviceName)).orElse(null);
    }

    public static boolean isServiceOperationCompleted(String serviceName) {
        MetadataAccess db = MetadataAccessFactory.getInstance();
        Service service = db.getService(serviceName);
        if (service == null) {
            throw new IllegalArgumentException("Service not found: " + serviceName);
        }

        String k8sYaml = service.getYaml();
        return K8sManager.isDeploymentReadyFromYaml(k8sYaml);
    }

    public static String createService(SqlCreateService sqlCreateService) throws Exception {
        String serviceName = K8sYamlUtils.serviceResourceId(sqlCreateService.getServiceName().getSimple());
        MetadataAccess db = MetadataAccessFactory.getInstance();
        Service existing = db.getService(serviceName);
        if (sqlCreateService.isIfNotExists() && existing != null) {
            return serviceName;
        }

        Service service = buildService(sqlCreateService, db, BuildMode.DEPLOYMENT);
        String oldYaml = existing == null ? null : existing.getYaml();
        service.setYaml(deploy(oldYaml, service.getYaml()));
        db.upsertService(service);
        serviceConfigCache.invalidate(service.getName());

        return service.getName();
    }

    private static String deploy(String oldYaml, String newYaml) {
        if (StringUtils.isBlank(newYaml)) {
            if (StringUtils.isNotBlank(oldYaml)) {
                K8sManager.deleteYaml(oldYaml);
            }
            return "";
        }

        String validated = K8sManager.validateYaml(newYaml);
        if (StringUtils.isNotBlank(oldYaml) && !K8sYamlUtils.hasSameResources(oldYaml, validated)) {
            K8sManager.deleteYamlAndWait(oldYaml);
        }
        K8sManager.applyYaml(validated);
        return validated;
    }

    /** Populates file metadata during initialization, before it is published to service lookups. */
    public static Service loadServiceDefinition(
            SqlCreateService sqlCreateService,
            MetadataAccess db
    ) throws Exception {
        Service service = buildService(sqlCreateService, db, BuildMode.DEFINITION);
        // Cache loaders may be waiting for the metadata factory's initialization lock.
        db.upsertService(service);
        return service;
    }

    private static Service buildService(
            SqlCreateService sqlCreateService,
            MetadataAccess db,
            BuildMode mode
    ) throws Exception {
        ServiceConf config = ModelEntityConverter.convertToServiceConf(sqlCreateService);
        Model model = ModelManager.getRequiredModel(db, config.getModelName());
        ModelConf definition = ModelEntityConverter.convertToModel(model.getDdl());
        config.setModelConfig(definition);

        String name = config.getCheckpointName();
        Checkpoint checkpoint = null;
        if (name != null) {
            checkpoint = db.getCheckpoint(config.getModelName(), name);
            config.setModelCheckpointDir(ModelManager.checkpointPath(definition, checkpoint, name));
        }

        ModelController controller = ModelControllerFactory.getRequiredModelController(definition);
        String modelDdl = model.getDdl();
        if (mode == BuildMode.DEPLOYMENT && StringUtils.isNotEmpty(name)) {
            requireServingCheckpoint(db, config, controller, checkpoint);
            modelDdl = checkpoint.getModelDdl();
        }

        String url = controller.getServiceUrl(definition, config);
        String yaml = "";
        if (mode == BuildMode.DEPLOYMENT) {
            yaml = controller.getServiceK8sYaml(definition, config);
            if (StringUtils.isNotEmpty(yaml)) {
                yaml = K8sYamlUtils.injectPodConfig(yaml, config.getParams());
            }
        }

        Service service = new Service();
        service.setName(config.getServiceName());
        service.setModelName(config.getModelName());
        service.setModelDdl(modelDdl);
        service.setCheckpointName(config.getCheckpointName());
        service.setDdl(SqlUnparseUtils.format(sqlCreateService));
        service.setYaml(yaml);
        service.setUrl(url);
        service.setCreatedAt(System.currentTimeMillis());
        service.setUpdatedAt(System.currentTimeMillis());
        service.setIfNotExists(sqlCreateService.isIfNotExists());

        return service;
    }

    private static void requireServingCheckpoint(MetadataAccess db, ServiceConf config,
                                                 ModelController controller, Checkpoint checkpoint) {
        if (checkpoint == null) {
            throw new IllegalArgumentException("checkpoint not exists: " + config.getCheckpointName()
                    + " for model " + config.getModelName());
        }
        CheckpointCompletion.refresh(db, checkpoint);
        if (!Consts.CHECKPOINT_STATUS_SUCCEEDED.equals(checkpoint.getStatus())) {
            throw new IllegalArgumentException("checkpoint status is not succeeded: " + checkpoint.getStatus()
                    + " for checkpoint " + config.getCheckpointName() + " for model " + config.getModelName());
        }
        String error = controller.validateServiceCheckpointType(checkpoint.getCheckpointType());
        if (error != null) {
            throw new IllegalArgumentException(error);
        }
    }

    public static void deleteService(String serviceName) {
        deleteService(serviceName, false);
    }

    /** Returns whether a service was deleted. */
    public static boolean deleteService(String serviceName, boolean ifExists) {
        serviceName = ResourceNames.normalize(serviceName);
        MetadataAccess db = MetadataAccessFactory.getInstance();
        Service service = db.getService(serviceName);
        if (service == null) {
            if (ifExists) {
                return false;
            }
            throw new IllegalArgumentException("service not exists: " + serviceName);
        }
        if (!StringUtils.isEmpty(service.getYaml())) {
            K8sManager.deleteYaml(service.getYaml());
        }
        db.deleteService(serviceName);
        serviceConfigCache.invalidate(serviceName);
        return true;
    }
}
