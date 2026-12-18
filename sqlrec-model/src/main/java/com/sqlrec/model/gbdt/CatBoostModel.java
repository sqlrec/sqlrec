package com.sqlrec.model.gbdt;

import com.sqlrec.model.gbdt.PipelineConfigUtils.ModelType;

public class CatBoostModel extends GbdtModelBase {

    public CatBoostModel() {
        super(ModelType.CATBOOST);
    }
}
