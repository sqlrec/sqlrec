package com.sqlrec.model.tzrec;

import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.schema.FieldSchema;

import java.util.List;
import java.util.Map;

/** Wide & Deep and DeepFM share a binary prediction head. */
public class WideAndDeepModel extends TzrecModelBase {

    @Override
    protected ModelType modelType() {
        return ModelType.WIDE_AND_DEEP;
    }

    @Override
    public List<FieldSchema> getOutputFields(ModelConf model) {
        return List.of(new FieldSchema("probs", "FLOAT"));
    }

    @Override
    protected String generateModelConfig(ModelConf model, Map<String, String> trainingOptions) {
        return PipelineConfigUtils.generateModelConfig(model, trainingOptions);
    }
}
