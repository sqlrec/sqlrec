package com.sqlrec.compiler;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.internal.utils.ResourceNames;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.SqlFunctionBindable;
import com.sqlrec.runtime.SqlFunctionBindable.InputTable;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.sql.parser.SqlCreateSqlFunction;
import com.sqlrec.sql.parser.SqlDefineInputTable;
import com.sqlrec.sql.parser.SqlIfCache;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.sql.parser.SqlReturn;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.SchemaUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.schema.Table;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlTypeNameSpec;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.sql.parser.ddl.SqlUseDatabase;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class FunctionCompiler {
    public enum FunctionCompileStage {
        FUNCTION_DEFINITION,
        FUNCTION_PARAM,
        FUNCTION_BODY,
        EXPECT_EMPTY_RETURN,
        FUNCTION_RETURN,
    }

    private FunctionCompileStage stage;
    private boolean isOrReplace;
    private final CalciteSchema schema;
    private String functionName;
    private SqlFunctionBindable compiledFunction;
    private final List<InputTable> inputs = new ArrayList<>();
    private final List<BindableInterface> statements = new ArrayList<>();
    private final List<String> sqlList;
    private final Set<String> cacheTableNames;
    private final CompileManager compileManager;
    private List<RelDataTypeField> returnDataFields;
    private boolean returnDataFieldsInitialized;

    public FunctionCompiler(CalciteSchema schema, CompileManager compileManager) {
        this.isOrReplace = false;
        this.stage = FunctionCompileStage.FUNCTION_DEFINITION;
        this.schema = schema != null ? schema : CalciteSchemaFactory.createCalciteSchema();
        this.sqlList = new ArrayList<>();
        this.compileManager = compileManager != null ? compileManager : new CompileManager();
        this.cacheTableNames = new HashSet<>();
    }

    public SqlFunctionBindable getFunctionBindable() {
        if (!isComplete()) {
            throw new RuntimeException("function compile not finish");
        }
        return compiledFunction;
    }

    public List<String> getSqlList() {
        return sqlList;
    }

    /** @deprecated Use {@link #isComplete()}. */
    @Deprecated
    public boolean isFunctionCompileFinish() {
        return isComplete();
    }

    public boolean isComplete() {
        return stage == FunctionCompileStage.FUNCTION_RETURN;
    }

    public void compileAllSql(List<String> sqls) throws Exception {
        for (String sql : sqls) {
            compile(sql);
        }
    }

    public void compile(String sql) throws Exception {
        compile(SqlRecSqlParser.parse(sql), sql);
    }

    public void compile(SqlNode node, String sql) throws Exception {
        switch (stage) {
            case FUNCTION_DEFINITION -> compileFunctionDefinition(node);
            case FUNCTION_PARAM -> compileInputOrBody(node, sql);
            case FUNCTION_BODY -> compileFunctionBody(node, sql);
            case EXPECT_EMPTY_RETURN -> compileEmptyTerminatingReturn(node, sql);
            case FUNCTION_RETURN -> throw new Exception("sql after return is invalid");
        }
        sqlList.add(sql);
    }

    private void compileFunctionDefinition(SqlNode node) {
        if (!(node instanceof SqlCreateSqlFunction definition)) {
            throw new RuntimeException("sql before function definition is invalid");
        }
        functionName = ResourceNames.of(definition.getFuncName());
        isOrReplace = definition.isOrReplace();
        stage = FunctionCompileStage.FUNCTION_PARAM;
    }

    private void compileInputOrBody(SqlNode node, String sql) throws Exception {
        if (node instanceof SqlDefineInputTable input) {
            registerInput(input);
            return;
        }
        stage = FunctionCompileStage.FUNCTION_BODY;
        compileFunctionBody(node, sql);
    }

    private void registerInput(SqlDefineInputTable input) throws Exception {
        var fields = resolveInputTableFields(input);
        fields.forEach(field -> DataTypeUtils.requireSupportedColumnType(field.getType()));
        String name = NodeUtils.normalizeTableName(input.getTableName().getSimple());
        if (inputs.stream().anyMatch(existing -> existing.name().equals(name))) {
            throw new IllegalArgumentException("duplicate input table: " + name);
        }
        inputs.add(new InputTable(name, fields));
        schema.add(name, CacheTable.placeholder(name, fields));
    }

    private List<RelDataTypeField> resolveInputTableFields(SqlDefineInputTable inputTable)
            throws Exception {
        if (inputTable.getLikeTable() == null) {
            return resolveColumnTypes(inputTable.getColumnList(), inputTable.getColumnTypeList());
        }

        String likeTableName = inputTable.getLikeTable().toString();
        Table table = SchemaUtils.getTableObj(schema, Consts.DEFAULT_SCHEMA_NAME, likeTableName);
        if (table == null) {
            throw new Exception("like table not found: " + likeTableName);
        }
        RelDataType rowType = table.getRowType(new JavaTypeFactoryImpl());
        return DataTypeUtils.runtimeFields(rowType.getFieldList());
    }

    private void compileFunctionBody(SqlNode node, String sql) throws Exception {
        rejectUseDatabase(node);
        var statement = compileManager.compileSql(node, schema, Consts.DEFAULT_SCHEMA_NAME, sql);
        collectReturnDataFields(statement);
        if (node instanceof SqlReturn) {
            finishFunction(statement);
            return;
        }
        addStatement(statement);
        if (isExhaustiveReturnIf(node)) {
            stage = FunctionCompileStage.EXPECT_EMPTY_RETURN;
        }
    }

    private static void rejectUseDatabase(SqlNode node) {
        if (node instanceof SqlUseDatabase) {
            throw new UnsupportedOperationException(
                    "USE is not supported inside SQL functions. Qualify tables in other databases as database.table.");
        }
        if (node instanceof SqlIfCache conditional) {
            rejectUseDatabase(conditional.getThenClause());
            rejectUseDatabase(conditional.getElseClause());
        }
    }

    private void compileEmptyTerminatingReturn(SqlNode node, String sql) throws Exception {
        if (!(node instanceof SqlReturn sqlReturn) || sqlReturn.getSource() != null) {
            throw new Exception(
                    "IF whose THEN and ELSE branches both RETURN must be followed by exactly one empty RETURN"
            );
        }

        // The empty RETURN is only the syntactic function terminator. Both IF branches
        // already determine the function's result schema and return at runtime.
        finishFunction(compileManager.compileSql(sqlReturn, schema, Consts.DEFAULT_SCHEMA_NAME, sql));
    }

    private boolean isExhaustiveReturnIf(SqlNode sqlNode) {
        if (!(sqlNode instanceof SqlIfCache sqlIf)) {
            return false;
        }
        return sqlIf.getThenClause() instanceof SqlReturn
                && sqlIf.getElseClause() instanceof SqlReturn;
    }

    private void finishFunction(BindableInterface terminator) throws Exception {
        terminator.setName(functionName + ":RETURN");
        statements.add(terminator);
        compiledFunction = new SqlFunctionBindable(functionName, inputs, statements, returnDataFields);
        stage = FunctionCompileStage.FUNCTION_RETURN;
    }

    private void addStatement(BindableInterface statement) {
        statements.add(statement);
        String suffix = ":" + statements.size();
        String table = statement.getCacheTableName();
        if (StringUtils.isNotEmpty(table)) {
            schema.add(table, CacheTable.placeholder(table, statement.getCacheTableDataFields()));
            if (cacheTableNames.add(table)) {
                suffix = "";
            }
        }
        statement.setName(functionName + ":" + statement.getName() + suffix);
    }

    private void collectReturnDataFields(BindableInterface bindable) {
        if (bindable.containsReturn()) {
            registerReturnDataFields(bindable.getReturnDataFields());
        }
    }

    private void registerReturnDataFields(List<RelDataTypeField> dataFields) {
        boolean hasDataFields = dataFields != null && !dataFields.isEmpty();
        if (!returnDataFieldsInitialized) {
            returnDataFields = hasDataFields ? dataFields : null;
            returnDataFieldsInitialized = true;
            return;
        }

        boolean previousHasData = returnDataFields != null && !returnDataFields.isEmpty();
        if (previousHasData != hasDataFields) {
            throw new RuntimeException("return statements must either all return data or all return empty");
        }
        if (hasDataFields) {
            returnDataFields = DataTypeUtils.mergeTableSchemas(returnDataFields, dataFields);
        }
    }

    private List<RelDataTypeField> resolveColumnTypes(List<SqlIdentifier> columnList, List<SqlTypeNameSpec> columnTypeList) {
        SqlValidator validator = NormalSqlCompiler.createSqlValidate(schema, Consts.DEFAULT_SCHEMA_NAME);
        return DataTypeUtils.getRelDataTypeFields(columnList, columnTypeList, validator);
    }

    public boolean isOrReplace() {
        return isOrReplace;
    }
}
