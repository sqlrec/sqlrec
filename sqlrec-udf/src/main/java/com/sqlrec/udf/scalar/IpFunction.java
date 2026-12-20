package com.sqlrec.udf.scalar;

import com.sqlrec.common.internal.utils.VectorMathUtils;

public class IpFunction extends VectorPairFunction {
    public IpFunction() {
        super("ip");
    }

    @Override
    public Double evaluate(Object emb1, Object emb2) {
        return evaluateVectors(emb1, emb2, VectorMathUtils::innerProduct);
    }
}
