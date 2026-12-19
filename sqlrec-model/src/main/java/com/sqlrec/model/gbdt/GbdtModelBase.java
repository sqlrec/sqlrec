package com.sqlrec.model.gbdt;

import com.sqlrec.common.model.*;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.model.gbdt.PipelineConfigUtils.ModelType;
import com.sqlrec.model.common.FieldTypeUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Shared training, export and scalar prediction for the three GBDT backends. */
public abstract class GbdtModelBase implements ModelController {

    static final String MISSING_FEATURE_COLUMNS = "GBDT model must declare at least one feature column besides the label";

    private final ModelType modelType;

    protected GbdtModelBase(ModelType modelType) {
        this.modelType = modelType;
    }

    @Override
    public final String getModelName() {
        return "gbdt." + modelType.getKey();
    }

    @Override
    public List<FieldSchema> getOutputFields(ModelConf model) {
        return Collections.singletonList(new FieldSchema("probs", "FLOAT"));
    }

    @Override
    public String checkModel(ModelConf model) {
        try {
            validateFeatures(modelType, model);
            return null;
        } catch (IllegalArgumentException invalid) {
            return invalid.getMessage();
        }
    }

    static List<FieldSchema> validateFeatures(ModelType modelType, ModelConf model) {
        Map<String, String> params = model.getParams();
        if (params == null || params.get(Config.LABEL_COLUMNS.getKey()) == null
                || params.get(Config.LABEL_COLUMNS.getKey()).isEmpty()) {
            throw new IllegalArgumentException("label_columns is required for GBDT model");
        }
        if (model.getInputFields() == null || model.getInputFields().isEmpty()) {
            throw new IllegalArgumentException("input_fields is required for GBDT model");
        }

        String labelCol = params.get(Config.LABEL_COLUMNS.getKey());
        if (labelCol.trim().isEmpty() || labelCol.contains(",") || !labelCol.equals(labelCol.trim())) {
            throw new IllegalArgumentException("GBDT label_columns must be a single column name without surrounding whitespace");
        }
        if (!isSupportedObjective(Config.OBJECTIVE.getValue(params))) {
            throw new IllegalArgumentException("GBDT serving supports only binary or regression objectives");
        }
        if (model.getInputFields().stream().noneMatch(field -> labelCol.equals(field.getName()))) {
            throw new IllegalArgumentException("Label column '" + labelCol + "' not found in input_fields");
        }
        List<FieldSchema> features = model.getInputFields().stream()
                .filter(field -> !labelCol.equals(field.getName()))
                .toList();
        if (features.isEmpty()) {
            throw new IllegalArgumentException(MISSING_FEATURE_COLUMNS);
        }

        // Validate feature field types.
        List<String> unsupported = new ArrayList<>();
        for (FieldSchema f : features) {
            String error = validateFeatureType(modelType, f.getName(), f.getType());
            if (error != null) {
                unsupported.add(error);
            }
        }
        if (!unsupported.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", unsupported));
        }
        return features;
    }

    /**
     * Validate that a feature type is supported by this model.
     * Returns an error message if unsupported, or {@code null} if valid.
     *
     * <ul>
     *   <li>CatBoost: supports int, bigint, string, float, double; array types are unsupported.</li>
     *   <li>LightGBM/XGBoost: supports float, double only; int, bigint, string, and array types are unsupported.</li>
     * </ul>
     */
    private static String validateFeatureType(ModelType modelType, String name, String type) {
        if (type == null) {
            return "Feature '" + name + "' has null type";
        }
        String lower = type.toLowerCase(Locale.ROOT);

        // Array types are unsupported by both frameworks.
        if (lower.startsWith("array<")) {
            return "gbdt." + modelType.getKey() + " does not support array-type features, but '" + name + "' is " + type;
        }

        if (modelType == ModelType.LIGHTGBM || modelType == ModelType.XGBOOST) {
            if (!lower.equals("float") && !lower.equals("double")) {
                return "gbdt." + modelType.getKey() + " only supports float/double features, but '" + name + "' is " + type
                        + ". Consider using CatBoost for categorical/integer features.";
            }
        } else {
            // CatBoost: int, bigint, string, float, double are valid.
            if (!FieldTypeUtils.isInteger(type)
                    && !lower.equals("string") && !lower.equals("float")
                    && !lower.equals("double")) {
                return "CatBoost only supports int/bigint/string/float/double features, but '"
                        + name + "' is " + type;
            }
        }
        return null;
    }

    /** Operation settings may override runtime parameters, but cannot change the model contract. */
    @Override
    public Map<String, String> resolveParams(ModelConf model, Map<String, String> overrides) {
        Map<String, String> params = ModelController.super.resolveParams(model, overrides);
        if (overrides != null) {
            if (overrides.containsKey("model") && !Objects.equals(getModelName(), overrides.get("model"))) {
                throw new IllegalArgumentException("Training/export/serving cannot change the model type; create a new model instead");
            }
            String labelKey = Config.LABEL_COLUMNS.getKey();
            String declaredLabel = model.getParams() == null ? null : model.getParams().get(labelKey);
            if (overrides.containsKey(labelKey) && !Objects.equals(declaredLabel, overrides.get(labelKey))) {
                throw new IllegalArgumentException("Training/export/serving cannot change label_columns; create a new model instead");
            }
        }
        String objective = Config.OBJECTIVE.getValue(params);
        if (!isSupportedObjective(objective)) {
            throw new IllegalArgumentException("GBDT serving supports only binary or regression objectives");
        }
        return params;
    }

    @Override
    public String genModelTrainK8sYaml(ModelConf model, ModelTrainConf trainConf) {
        trainConf.setParams(resolveParams(model, trainConf.getParams()));
        String pipelineConfig = PipelineConfigUtils.generateTrainConfig(modelType, model, trainConf);
        String shell = ShellUtils.genTrainModelShell(modelType);
        return GbdtK8sYamlUtils.genJobYaml(pipelineConfig, shell, trainConf.getId(), trainConf.getParams());
    }

    @Override
    public List<String> getExportCheckpoints(ModelExportConf exportConf) {
        String name = exportConf.getCheckpointName();
        if (name == null || name.isEmpty()) {
            throw new IllegalArgumentException("checkpoint_name is required for GBDT export");
        }
        return Collections.singletonList(name + "_export");
    }

    @Override
    public String getExportCleanPath(ModelExportConf exportConf) {
        return null;
    }

    @Override
    public String genModelExportK8sYaml(ModelConf model, ModelExportConf exportConf) {
        exportConf.setParams(resolveParams(model, exportConf.getParams()));
        String pipelineConfig = PipelineConfigUtils.generateExportConfig(exportConf);
        String shell = ShellUtils.genExportModelShell(modelType);
        return GbdtK8sYamlUtils.genJobYaml(pipelineConfig, shell, exportConf.getId(), exportConf.getParams());
    }

    @Override
    public String getServiceUrl(ModelConf model, ServiceConf serviceConf) {
        return GbdtK8sYamlUtils.getServiceUrl(serviceConf.getId(), serviceConf.getParams());
    }

    @Override
    public String getServiceK8sYaml(ModelConf model, ServiceConf serviceConf) {
        return GbdtK8sYamlUtils.getServiceK8sYaml(modelType, serviceConf);
    }
    private static boolean isSupportedObjective(String objective) {
        return "binary".equals(objective) || "regression".equals(objective);
    }

}
