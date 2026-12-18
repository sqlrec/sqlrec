package com.sqlrec.model.tzrec;

import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.model.ModelExportConf;
import com.sqlrec.common.schema.FieldSchema;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** One training job produces two independently served towers. */
public class DSSMModel extends TzrecModelBase {

    @Override
    protected ModelType modelType() {
        return ModelType.DSSM;
    }

    @Override
    public List<FieldSchema> getOutputFields(ModelConf model) {
        return Arrays.asList(
                new FieldSchema("user_tower_emb", "ARRAY<FLOAT>"),
                new FieldSchema("item_tower_emb", "ARRAY<FLOAT>")
        );
    }

    @Override
    protected String generateModelConfig(ModelConf model, Map<String, String> trainingOptions) {
        return PipelineConfigUtils.generateDSSMModelConfig(model, trainingOptions);
    }

    @Override
    public List<String> getExportCheckpoints(ModelExportConf exportConf) {
        String exportBaseName = exportConf.getCheckpointName() + "_export";
        return Arrays.asList(exportBaseName + "/item", exportBaseName + "/user");
    }

    @Override
    public String getExportCleanPath(ModelExportConf exportConf) {
        return exportConf.getBaseModelDir() + "_export";
    }
}
