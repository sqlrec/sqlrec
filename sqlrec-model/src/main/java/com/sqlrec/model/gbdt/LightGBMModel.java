package com.sqlrec.model.gbdt;

import com.sqlrec.model.gbdt.PipelineConfigUtils.ModelType;

public class LightGBMModel extends GbdtModelBase {

    public LightGBMModel() {
        super(ModelType.LIGHTGBM);
    }
}
