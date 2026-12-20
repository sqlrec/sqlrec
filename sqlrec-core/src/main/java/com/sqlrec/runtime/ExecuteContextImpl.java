package com.sqlrec.runtime;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.model.ModelConf;
import com.sqlrec.common.model.ModelController;
import com.sqlrec.common.model.ServiceConf;
import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.model.ModelControllerFactory;
import com.sqlrec.model.ServiceManager;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

public class ExecuteContextImpl implements ExecuteContext {
    private final Map<String, String> variableMap;
    private final List<String> callPath;
    private Object traceContext;
    private final FunctionReturnState functionReturnState;

    private final ExecuteContextImpl parent;
    private volatile boolean cancelled = false;
    private final CalciteSchema executionSchema;

    public ExecuteContextImpl(CalciteSchema schema) {
        executionSchema = Objects.requireNonNull(schema, "schema");
        variableMap = new ConcurrentHashMap<>();
        variableMap.put(Consts.LOG_ID, UUID.randomUUID().toString());
        callPath = List.of();
        functionReturnState = null;
        parent = null;
    }

    private ExecuteContextImpl(
            ExecuteContextImpl parentContext, CalciteSchema schema,
            FunctionReturnState functionReturnState, List<String> callPath
    ) {
        variableMap = parentContext.variableMap;
        this.callPath = callPath;
        traceContext = parentContext.traceContext;
        this.functionReturnState = functionReturnState;
        executionSchema = Objects.requireNonNull(schema, "schema");
        parent = parentContext;
    }

    public CalciteSchema getSchema() {
        return executionSchema;
    }

    public String getVariable(String key) {
        String value = variableMap.get(key);
        if (value == null && SqlRecConfigs.ENABLE_VARIABLE_ENV_FALLBACK.getValue()) {
            return System.getenv(key);
        }
        return value;
    }

    public void setVariable(String key, String value) {
        if (value == null) {
            variableMap.remove(key);
        } else {
            variableMap.put(key, value);
        }
    }

    @Override
    public Map<String, String> getVariables() {
        return variableMap;
    }

    @Override
    public String getLogId() {
        return variableMap.get(Consts.LOG_ID);
    }

    @Override
    public void setTraceContext(Object context) {
        this.traceContext = context;
    }

    @Override
    public Object getTraceContext() {
        return this.traceContext;
    }

    @Override
    public ServiceConf getServiceConfig(String serviceName) {
        return ServiceManager.getServiceConfig(serviceName);
    }

    @Override
    public ModelController getModelController(ModelConf modelConfig) {
        return ModelControllerFactory.getModelController(modelConfig);
    }

    ExecuteContextImpl enterFunction(String name) {
        if (callPath.contains(name)) {
            throw new RuntimeException("Circular dependency detected: " + name +
                    " in stack: " + String.join("->", callPath));
        }
        var path = new ArrayList<>(callPath);
        path.add(name);
        return new ExecuteContextImpl(this, executionSchema, new FunctionReturnState(), List.copyOf(path));
    }

    /** Starts a new RETURN scope while sharing session variables and ancestor cancellation. */
    public ExecuteContextImpl childWithIsolatedReturn() {
        return new ExecuteContextImpl(this, executionSchema, new FunctionReturnState(), callPath);
    }

    public void commitFunctionReturnFrom(ExecuteContextImpl isolatedContext) {
        if (isolatedContext == null || isolatedContext.functionReturnState == null) {
            throw new IllegalArgumentException("isolated return context is not available");
        }
        if (isolatedContext.functionReturnState == functionReturnState) {
            throw new IllegalArgumentException("return context is not isolated");
        }
        if (isolatedContext.functionReturnState.hasReturned()) {
            returnFromFunction(isolatedContext.functionReturnState.getResult());
        }
    }

    public void returnFromFunction(Enumerable<Object[]> result) {
        if (functionReturnState == null) {
            throw new RuntimeException("return statement must execute inside a SQL function");
        }
        functionReturnState.complete(result);
    }

    public boolean hasReturnedFromFunction() {
        return functionReturnState != null && functionReturnState.hasReturned();
    }

    public Enumerable<Object[]> getFunctionReturnResult() {
        if (functionReturnState == null) {
            throw new IllegalStateException("SQL function return state is not available");
        }
        return functionReturnState.getResult();
    }

    @Override
    public void cancel() {
        // Publication checks cancellation under the same schema monitor.
        // Isolated function/partition schemas do not block one another.
        synchronized (executionSchema) {
            cancelled = true;
        }
    }

    @Override
    public boolean isCancelled() {
        ExecuteContextImpl current = this;
        while (current != null) {
            if (current.cancelled) {
                return true;
            }
            current = current.parent;
        }
        return false;
    }

    /** Shares session variables, schema, RETURN state and the immutable call path. */
    public ExecuteContextImpl child() {
        return child(executionSchema);
    }

    /** Uses a different schema while retaining the parent's RETURN state and cancellation. */
    ExecuteContextImpl child(CalciteSchema schema) {
        return new ExecuteContextImpl(this, schema, functionReturnState, callPath);
    }

    private static class FunctionReturnState {
        private volatile boolean returned;
        private Enumerable<Object[]> result;

        private synchronized void complete(Enumerable<Object[]> result) {
            if (returned) {
                throw new IllegalStateException("SQL function has already returned");
            }
            this.result = result;
            returned = true;
        }

        private boolean hasReturned() {
            return returned;
        }

        private Enumerable<Object[]> getResult() {
            if (!returned) {
                throw new IllegalStateException("SQL function has not returned");
            }
            return result;
        }
    }
}
