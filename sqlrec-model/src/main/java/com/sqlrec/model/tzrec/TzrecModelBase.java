package com.sqlrec.model.tzrec;

import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.model.ModelController;
import com.sqlrec.common.model.ModelExportConf;
import com.sqlrec.common.model.ModelTrainConf;
import com.sqlrec.common.model.ServiceConf;
import com.sqlrec.model.common.ModelConfigUtils;

import java.util.List;
import java.util.Map;

/** Assembles the pipeline config and Kubernetes resources for TZRec models. */
public abstract class TzrecModelBase implements ModelController {

    protected enum ModelType {
        WIDE_AND_DEEP("tzrec.wide_and_deep"),
        DEEP_FM("tzrec.deepfm"),
        DSSM("tzrec.dssm"),
        MMOE("tzrec.mmoe"),
        ROCKET_LAUNCHING("tzrec.rocket_launching");

        final String modelName;

        ModelType(String modelName) {
            this.modelName = modelName;
        }

        boolean matches(ModelConf model) {
            return model.getParams() != null && modelName.equals(model.getParams().get("model"));
        }
    }

    protected abstract ModelType modelType();

    @Override
    public final String getModelName() {
        return modelType().modelName;
    }

    @Override
    public String checkModel(ModelConf model) {
        return FeatureOptions.validate(model, modelType());
    }

    @Override
    public List<String> getExportCheckpoints(ModelExportConf export) {
        return List.of(export.getCheckpointName() + "_export");
    }

    @Override
    public String getExportCleanPath(ModelExportConf export) {
        return null;
    }

    /** Generates the model-specific section of the pipeline config. */
    protected abstract String generateModelConfig(ModelConf model, Map<String, String> trainingOptions);

    protected final String generateTrainConfig(ModelConf model, ModelTrainConf trainConf) {
        return PipelineConfigUtils.generateTrainConfigPrefix(model, trainConf)
                .append(generateModelConfig(model, trainConf.getParams()))
                .toString();
    }

    protected final String generateExportConfig(ModelConf model, ModelExportConf exportConf) {
        // The model section uses the defaults for training-only options during export.
        return PipelineConfigUtils.generateExportConfigPrefix(model, exportConf)
                .append(generateModelConfig(model, Map.of()))
                .toString();
    }

    @Override
    public String genModelTrainK8sYaml(ModelConf model, ModelTrainConf trainConf) {
        model = prepareModel(model);
        trainConf.setParams(ModelConfigUtils.mergeParams(model.getParams(), trainConf.getParams()));
        TzrecK8sYamlUtils.prepareRuntime(trainConf.getParams());
        TrainingOptions.validate(model, trainConf.getParams());
        TrainingOptions.validateModelDir(trainConf.getParams(), trainConf.getModelDir());
        String pipelineConfig = generateTrainConfig(model, trainConf);
        String shell = ShellUtils.genTrainModelShell(trainConf);
        return TzrecK8sYamlUtils.genJobYaml(pipelineConfig, shell, trainConf.getId(), trainConf.getParams());
    }

    @Override
    public String genModelExportK8sYaml(ModelConf model, ModelExportConf exportConf) {
        model = prepareModel(model);
        Map<String, String> params = ModelConfigUtils.mergeParams(model.getParams(), exportConf.getParams());
        TzrecK8sYamlUtils.prepareRuntime(params);
        params.put("nnodes", "1");
        params.put("nproc_per_node", "1");
        exportConf.setParams(params);
        String exportDir = exportConf.getBaseModelDir() + "_export";
        String pipelineConfig = generateExportConfig(model, exportConf);
        String shell = ShellUtils.genExportModelShell(exportDir);
        return TzrecK8sYamlUtils.genJobYaml(pipelineConfig, shell, exportConf.getId(), params);
    }

    @Override
    public String getServiceUrl(ModelConf model, ServiceConf serviceConf) {
        Map<String, String> params = ModelConfigUtils.mergeParams(model.getParams(), serviceConf.getParams());
        return TzrecK8sYamlUtils.getServiceUrl(serviceConf.getId(), params);
    }

    @Override
    public String getServiceK8sYaml(ModelConf model, ServiceConf serviceConf) {
        Map<String, String> params = ModelConfigUtils.mergeParams(model.getParams(), serviceConf.getParams());
        TzrecK8sYamlUtils.prepareRuntime(params);
        if (Config.REPLICAS.getValue(params) < 1) throw new IllegalArgumentException("replicas must be positive");
        serviceConf.setParams(params);
        return TzrecK8sYamlUtils.getServiceK8sYaml(serviceConf, params);
    }

    private ModelConf prepareModel(ModelConf source) {
        ModelConf model = new ModelConf();
        model.setModelName(source.getModelName());
        model.setInputFields(source.getInputFields());
        model.setPath(source.getPath());
        model.setDdl(source.getDdl());
        model.setParams(ModelConfigUtils.mergeParams(source.getParams(), Map.of("model", getModelName())));
        String error = checkModel(model);
        if (error != null) throw new IllegalArgumentException(error);
        return model;
    }

}
