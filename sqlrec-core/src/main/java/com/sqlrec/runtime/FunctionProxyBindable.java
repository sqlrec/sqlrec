package com.sqlrec.runtime;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.schema.JavaFunctionUtils;
import com.sqlrec.sql.parser.SqlCallSqlFunction;
import com.sqlrec.sql.parser.SqlGetVariable;
import com.sqlrec.utils.ExecutorServiceUtils;
import com.sqlrec.utils.NodeUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;

import java.util.List;
import java.util.Objects;
import java.util.Set;

public class FunctionProxyBindable extends ForwardingBindable {
    private final SqlCallSqlFunction call;
    private final BindableInterface delegate;
    private final List<RelDataTypeField> declaredReturnFields;
    private final PartitionExecutor partitionExecutor;

    FunctionProxyBindable(SqlCallSqlFunction call, List<RelDataTypeField> declaredReturnFields) {
        if (declaredReturnFields == null) {
            throw new RuntimeException("return data fields is null");
        }
        this.call = call;
        this.delegate = null;
        this.declaredReturnFields = DataTypeUtils.nullableLikeFields(declaredReturnFields);
        this.partitionExecutor = createPartitionExecutor(call);
    }

    FunctionProxyBindable(SqlCallSqlFunction call, BindableInterface delegate) {
        this.call = call;
        this.delegate = Objects.requireNonNull(delegate);
        this.declaredReturnFields = null;
        this.partitionExecutor = createPartitionExecutor(call);
    }

    private static PartitionExecutor createPartitionExecutor(SqlCallSqlFunction call) {
        if (call.getPartitionBy() == null) {
            return null;
        }
        if (!(call.getPartitionBy() instanceof SqlIdentifier identifier)) {
            throw new RuntimeException("PARTITION BY must be a simple identifier");
        }
        String table = identifier.getSimple();
        if (!normalizedInputTableNames(call).contains(NodeUtils.normalizeTableName(table))) {
            throw new RuntimeException("PARTITION BY table '" + table + "' must be one of the function input tables");
        }
        SqlNode size = call.getPartitionSize();
        if (!(size instanceof SqlLiteral || size instanceof SqlGetVariable)) {
            throw new RuntimeException("SIZE must be an integer literal or get()");
        }
        return new PartitionExecutor(table, size);
    }

    public static BindableInterface getFunctionBindable(
            SqlCallSqlFunction callSqlFunction,
            CalciteSchema schema,
            CompileManager compileManager
    ) throws Exception {
        return FunctionBindableFactory.create(callSqlFunction, schema, compileManager);
    }

    @Override
    protected BindableInterface metadataDelegate() {
        return delegate;
    }

    @Override
    public Enumerable<Object[]> bind(ExecuteContextImpl context) {
        BindableInterface targetBindable = resolveBindable(context);

        if (call.isAsync()) {
            var metrics = new ExecutionMetrics(context);
            ExecutorServiceUtils.submit(() -> metrics.measureAsync(() -> executeTarget(targetBindable, context)));
            metrics.recordAsyncSubmitted();
            return null;
        }
        return executeTarget(targetBindable, context);
    }

    private Enumerable<Object[]> executeTarget(
            BindableInterface target, ExecuteContextImpl context) {
        return partitionExecutor == null
                ? target.bind(context)
                : partitionExecutor.execute(context, target);
    }

    private BindableInterface resolveBindable(ExecuteContextImpl context) {
        if (delegate != null) {
            return delegate;
        }

        String functionName = resolveFunctionName(context);
        try {
            BindableInterface target = FunctionBindableFactory.createByName(
                    functionName, context.getSchema(), call.getInputTableList(), declaredReturnFields, new CompileManager()
            );
            ExecutionMetrics.recordDynamicCall(context, functionName);
            return target;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private String resolveFunctionName(ExecuteContext context) {
        SqlGetVariable funcNameVariable = call.getFuncNameVariable();
        String functionName = RuntimeValueResolver.resolveVariable(funcNameVariable, context,
                RuntimeValueResolver.MissingValuePolicy.NULL_OR_EMPTY);
        // A declared default is returned even when it is empty, matching dynamic call semantics.
        if ((functionName != null && !functionName.isEmpty()) || funcNameVariable.hasDefaultValue()) {
            return functionName;
        }
        throw new RuntimeException("cant get function name from variable: "
                + RuntimeValueResolver.variableName(funcNameVariable));
    }

    @Override
    public List<RelDataTypeField> getReturnDataFields() {
        return delegate == null ? declaredReturnFields : delegate.getReturnDataFields();
    }

    @Override
    public boolean isParallelizable() {
        return call.isAsync() || super.isParallelizable();
    }

    @Override
    public boolean isTimeoutAble(ExecuteContextImpl context) {
        if (delegate != null) {
            return delegate.isTimeoutAble(context);
        }
        try {
            return JavaFunctionUtils.hasTableFunction(Consts.DEFAULT_SCHEMA_NAME, resolveFunctionName(context));
        } catch (RuntimeException e) {
            return false;
        }
    }

    @Override
    public Set<String> getReadTables() {
        return delegate == null ? normalizedInputTableNames(call) : delegate.getReadTables();
    }

    private static Set<String> normalizedInputTableNames(SqlCallSqlFunction call) {
        Set<String> names = NodeUtils.inputTableNames(call.getInputTableList());
        return NodeUtils.normalizeTableNames(names);
    }
}
