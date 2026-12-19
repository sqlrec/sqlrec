package com.sqlrec.model.external;

import com.sqlrec.common.model.*;
import com.sqlrec.common.schema.FieldSchema;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

public class ExternalModel implements ModelController {
    @Override
    public String getModelName() {
        return "external";
    }

    @Override
    public List<FieldSchema> getOutputFields(ModelConf model) {
        List<FieldSchema> outputFields = new ArrayList<>();
        String outputFieldsStr = Config.OUTPUT_COLUMNS.getValue(model.getParams());
        if (StringUtils.isNotEmpty(outputFieldsStr)) {
            String[] fieldParts = outputFieldsStr.split(",");
            for (String fieldPart : fieldParts) {
                String[] nameType = fieldPart.split(":");
                if (nameType.length == 2) {
                    outputFields.add(new FieldSchema(nameType[0].trim(), nameType[1].trim()));
                }
            }
        }
        return outputFields;
    }

    @Override
    public String checkModel(ModelConf model) {
        return null;
    }

    @Override
    public String genModelTrainK8sYaml(ModelConf model, ModelTrainConf trainConf) {
        throw new UnsupportedOperationException("External model does not support training");
    }

    @Override
    public List<String> getExportCheckpoints(ModelExportConf exportConf) {
        throw new UnsupportedOperationException("External model does not support export");
    }

    @Override
    public String getExportCleanPath(ModelExportConf exportConf) {
        throw new UnsupportedOperationException("External model does not support export");
    }

    @Override
    public String genModelExportK8sYaml(ModelConf model, ModelExportConf exportConf) {
        throw new UnsupportedOperationException("External model does not support export");
    }

    @Override
    public Map<String, String> resolveParams(ModelConf model, Map<String, String> overrides) {
        return new LinkedHashMap<>(overrides == null ? Map.of() : overrides);
    }

    @Override
    public String getServiceUrl(ModelConf model, ServiceConf serviceConf) {
        return Config.URL.getValue(serviceConf.getParams());
    }

    @Override
    public String getServiceK8sYaml(ModelConf model, ServiceConf serviceConf) {
        return "";
    }

    @Override
    public String validateServiceCheckpointType(String checkpointType) {
        // External model serves an external URL and does not require an exported checkpoint.
        return null;
    }
}
