package com.sqlrec.model.gbdt;

import com.sqlrec.model.gbdt.PipelineConfigUtils.ModelType;

public class XGBoostModel extends GbdtModelBase {

    public XGBoostModel() {
        super(ModelType.XGBOOST);
    }
}
