package com.sqlrec.common.internal;

import org.apache.calcite.DataContext;

import java.util.Map;

public interface SqlRecDataContext extends DataContext {
    String getVariable(String key);

    Map<String, String> getVariables();
}
