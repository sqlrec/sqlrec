package com.sqlrec.model.tzrec;

/** Explicit DeepFM backend. */
public class DeepFMModel extends WideAndDeepModel {
    @Override
    protected ModelType modelType() {
        return ModelType.DEEP_FM;
    }
}
