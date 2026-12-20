package com.sqlrec.udf.scalar;

import com.sqlrec.common.internal.utils.VectorMathUtils;

public class L2Function extends VectorPairFunction {
    public L2Function() {
        super("l2");
    }

    @Override
    public Double evaluate(Object emb1, Object emb2) {
        return evaluateVectors(emb1, emb2, VectorMathUtils::squaredL2Distance);
    }
}
