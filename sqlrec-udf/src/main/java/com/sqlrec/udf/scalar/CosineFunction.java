package com.sqlrec.udf.scalar;

import com.sqlrec.common.internal.utils.VectorMathUtils;

public class CosineFunction extends VectorPairFunction {
    public CosineFunction() {
        super("cosine");
    }

    @Override
    public Double evaluate(Object emb1, Object emb2) {
        return evaluateVectors(emb1, emb2, VectorMathUtils::cosineSimilarity);
    }
}
