package com.sqlrec.model.common;

import com.google.gson.JsonObject;
import com.sqlrec.common.model.ModelConf;
import com.sqlrec.model.gbdt.LightGBMModel;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ModelConfigUtilsTest {

    @Test
    void mergesParametersWithOverridesTakingPrecedence() {
        ModelConf model = new ModelConf();
        model.setParams(Map.of("model", "gbdt.lightgbm", "shared", "base"));
        Map<String, String> merged = new LightGBMModel().resolveParams(model,
                Map.of("shared", "override", "service", "value"));

        assertEquals("gbdt.lightgbm", merged.get("model"));
        assertEquals("override", merged.get("shared"));
        assertEquals("value", merged.get("service"));
    }

    @Test
    void prettyJsonKeepsUnicodeAndIncludesTrailingNewline() {
        JsonObject config = new JsonObject();
        config.addProperty("prompt", "推荐<商品>");

        assertEquals("{\n  \"prompt\": \"推荐<商品>\"\n}\n", ModelConfigUtils.toPrettyJson(config));
    }
}
