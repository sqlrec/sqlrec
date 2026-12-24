package com.sqlrec.runtime;

import com.sqlrec.udf.scalar.GetFunction;
import org.apache.calcite.jdbc.CalciteSchema;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ExecuteContextImplVariableTest {
    private final CalciteSchema schema = CalciteSchema.createRootSchema(false);
    private final ExecuteContextImpl context = new ExecuteContextImpl(schema);
    private final SqlRecDataContextImpl dataContext = new SqlRecDataContextImpl(Map.of(), context);

    @Test
    void executionVariablesIgnoreProcessEnvironment() {
        assertNotNull(System.getenv("PATH"));
        assertNull(context.getVariable("PATH"));
        assertNull(context.child().getVariable("PATH"));
        assertNull(GetFunction.evaluate(dataContext, "PATH"));
        assertEquals("default", GetFunction.evaluate(dataContext, "PATH", "default"));
        assertFalse(context.getVariables().containsKey("PATH"));
    }

    @Test
    void explicitValuesIncludingEmptyStringsAreVisibleUntilRemoved() {
        context.setVariable("PATH", "explicit");
        assertEquals("explicit", context.child().getVariable("PATH"));
        assertEquals("explicit", GetFunction.evaluate(dataContext, "PATH", "default"));
        context.setVariable("PATH", "");
        assertEquals("", GetFunction.evaluate(dataContext, "PATH", "default"));
        context.setVariable("PATH", null);
        assertNull(context.getVariable("PATH"));
        assertEquals("default", GetFunction.evaluate(dataContext, "PATH", "default"));
    }
}
