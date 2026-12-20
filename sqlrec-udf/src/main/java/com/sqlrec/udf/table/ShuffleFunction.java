package com.sqlrec.udf.table;

import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.RowTransformUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ShuffleFunction {
    public CacheTable evaluate(CacheTable input) {
        List<Object[]> newData = new ArrayList<>(RowTransformUtils.materializeRows(input));
        Collections.shuffle(newData);

        return CacheTable.fromRows("output", newData, input.getDataFields());
    }
}
