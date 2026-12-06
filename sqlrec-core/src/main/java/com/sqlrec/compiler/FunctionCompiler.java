package com.sqlrec.compiler;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.ResourceNames;
import com.sqlrec.common.utils.SqlStatementUtils;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.SqlFunctionBindable;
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
import java.util.Locale;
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
    private final SqlFunctionBindable sqlFunctionBindable;
    private final List<String> sqlList;
    private final Set<String> cacheTableNames;
    private final CompileManager compileManager;
    private List<RelDataTypeField> returnDataFields;
    private boolean returnDataFieldsInitialized;

    public FunctionCompiler(CalciteSchema schema, CompileManager compileManager) {
        this.isOrReplace = false;
        this.stage = FunctionCompileStage.FUNCTION_DEFINITION;
        this.schema = schema != null ? schema : CalciteSchemaFactory.createCalciteSchema();
        this.sqlFunctionBindable = new SqlFunctionBindable(
                new ArrayList<>(),
                new ArrayList<>(),
                null
        );
        this.sqlList = new ArrayList<>();
        this.compileManager = compileManager != null ? compileManager : new CompileManager();
        this.cacheTableNames = new HashSet<>();
    }

    public SqlFunctionBindable getFunctionBindable() {
        if (!isFunctionCompileFinish()) {
            throw new RuntimeException("function compile not finish");
        }
        return sqlFunctionBindable;
    }

    public List<String> getSqlList() {
        return sqlList;
    }

    public boolean isFunctionCompileFinish() {
        return stage == FunctionCompileStage.FUNCTION_RETURN;
    }

    public void compileAllSql(List<String> sqls) throws Exception {
        for (String sql : sqls) {
            compile(sql);
        }
    }

    public void compile(String sql) throws Exception {
        SqlNode flinkSqlNode = SqlRecSqlParser.parse(sql);
        compile(flinkSqlNode, sql);
    }

    public void compile(SqlNode flinkSqlNode, String sql) throws Exception {
        switch (stage) {
            case FUNCTION_DEFINITION -> compileFunctionDefinition(flinkSqlNode);
            case FUNCTION_PARAM -> compileFunctionParam(flinkSqlNode, sql);
            case FUNCTION_BODY -> compileFunctionBody(flinkSqlNode, sql);
            case EXPECT_EMPTY_RETURN -> compileEmptyTerminatingReturn(flinkSqlNode, sql);
            case FUNCTION_RETURN -> throw new Exception("sql after return is invalid");
        }
        sqlList.add(sql);
    }

    private void compileFunctionDefinition(SqlNode flinkSqlNode) {
        if (flinkSqlNode instanceof SqlCreateSqlFunction sqlCreateFunction) {
            sqlFunctionBindable.setFunName(ResourceNames.of(sqlCreateFunction.getFuncName()));
            isOrReplace = sqlCreateFunction.isOrReplace();
            stage = FunctionCompileStage.FUNCTION_PARAM;
        } else {
            throw new RuntimeException("sql before function definition is invalid");
        }
    }

    private void compileFunctionParam(SqlNode flinkSqlNode, String sql) throws Exception {
        if (flinkSqlNode instanceof SqlDefineInputTable inputTable) {
            List<RelDataTypeField> relDataTypeFields = resolveInputTableFields(inputTable);
            relDataTypeFields.forEach(field -> DataTypeUtils.requireSupportedColumnType(field.getType()));
            String tableName = NodeUtils.normalizeTableName(inputTable.getTableName().getSimple());
            if (sqlFunctionBindable.getInputTables().stream().anyMatch(input -> input.getKey().equals(tableName))) {
                throw new IllegalArgumentException("duplicate input table: " + tableName);
            }
            sqlFunctionBindable.addInputTable(tableName, relDataTypeFields);
            CacheTable tmpTable = new CacheTable(
                    tableName,
                    null,
                    relDataTypeFields
            );
            schema.add(tableName, tmpTable);
        } else {
            stage = FunctionCompileStage.FUNCTION_BODY;
            compileFunctionBody(flinkSqlNode, sql);
        }
    }

    private List<RelDataTypeField> resolveInputTableFields(SqlDefineInputTable inputTable)
            throws Exception {
        if (inputTable.getLikeTable() == null) {
            return getTableFieldsTypes(inputTable.getColumnList(), inputTable.getColumnTypeList());
        }

        String likeTableName = inputTable.getLikeTable().toString();
        Table table = SchemaUtils.getTableObj(schema, Consts.DEFAULT_SCHEMA_NAME, likeTableName);
        if (table == null) {
            throw new Exception("like table not found: " + likeTableName);
        }
        RelDataType rowType = table.getRowType(new JavaTypeFactoryImpl());
        return rowType.getFieldList();
    }

    private void compileFunctionBody(SqlNode flinkSqlNode, String sql) throws Exception {
        rejectUseDatabase(flinkSqlNode);
        if (flinkSqlNode instanceof SqlReturn sqlReturn) {
            compileTopLevelReturn(sqlReturn, sql);
        } else {
            BindableInterface bindable = compileManager.compileSql(
                    flinkSqlNode, schema, Consts.DEFAULT_SCHEMA_NAME, sql
            );
            collectReturnDataFields(bindable);
            addBodyBindable(bindable, sql, false);
            if (isExhaustiveReturnIf(flinkSqlNode)) {
                stage = FunctionCompileStage.EXPECT_EMPTY_RETURN;
            }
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

    private void compileEmptyTerminatingReturn(SqlNode flinkSqlNode, String sql) throws Exception {
        if (!(flinkSqlNode instanceof SqlReturn sqlReturn) || !isEmptyReturn(sqlReturn)) {
            throw new Exception(
                    "IF whose THEN and ELSE branches both RETURN must be followed by exactly one empty RETURN"
            );
        }

        // The empty RETURN is only the syntactic function terminator. Both IF branches
        // already determine the function's result schema and return at runtime.
        compileTopLevelReturn(sqlReturn, sql, false);
    }

    private boolean isExhaustiveReturnIf(SqlNode sqlNode) {
        if (!(sqlNode instanceof SqlIfCache sqlIf)) {
            return false;
        }
        return sqlIf.getThenClause() instanceof SqlReturn
                && sqlIf.getElseClause() instanceof SqlReturn;
    }

    private boolean isEmptyReturn(SqlReturn sqlReturn) {
        return sqlReturn.getTableName() == null
                && sqlReturn.getSelect() == null
                && sqlReturn.getCallSqlFunction() == null;
    }

    private void compileTopLevelReturn(SqlReturn sqlReturn, String sql) throws Exception {
        compileTopLevelReturn(sqlReturn, sql, true);
    }

    private void compileTopLevelReturn(
            SqlReturn sqlReturn,
            String sql,
            boolean collectDataFields
    ) throws Exception {
        BindableInterface returnBindable = compileManager.compileSql(
                sqlReturn, schema, Consts.DEFAULT_SCHEMA_NAME, sql
        );
        if (collectDataFields) {
            collectReturnDataFields(returnBindable);
        }
        addBodyBindable(returnBindable, sql, true);
        sqlFunctionBindable.setReturnDataFields(returnDataFields);
        sqlFunctionBindable.init();
        stage = FunctionCompileStage.FUNCTION_RETURN;
    }

    private void addBodyBindable(BindableInterface bindable, String sql, boolean returnNode) {
        sqlFunctionBindable.addBindable(bindable);
        int bindableIndex = sqlFunctionBindable.getBindableList().size();
        String tableName = bindable.getCacheTableName();
        if (returnNode) {
            bindable.setName(sqlFunctionBindable.getFunName() + ":RETURN");
        } else if (StringUtils.isNotEmpty(tableName)) {
            CacheTable tmpTable = new CacheTable(
                    tableName,
                    null,
                    bindable.getCacheTableDataFields()
            );
            schema.add(tableName, tmpTable);
            if (cacheTableNames.add(tableName)) {
                bindable.setName(sqlFunctionBindable.getFunName() + ":" + tableName);
            } else {
                bindable.setName(sqlFunctionBindable.getFunName() +
                        ":" + tableName + ":" + bindableIndex);
            }
        } else {
            bindable.setName(sqlFunctionBindable.getFunName() + ":" +
                    SqlStatementUtils.firstWord(sql).toLowerCase(Locale.ROOT) + ":" + bindableIndex);
        }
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

        boolean returnHasDataFields = returnDataFields != null && !returnDataFields.isEmpty();
        if (returnHasDataFields != hasDataFields) {
            throw new RuntimeException("return statements must either all return data or all return empty");
        }
        if (hasDataFields) {
            returnDataFields = DataTypeUtils.mergeTableSchemas(returnDataFields, dataFields);
        }
    }

    private List<RelDataTypeField> getTableFieldsTypes(List<SqlIdentifier> columnList, List<SqlTypeNameSpec> columnTypeList) {
        SqlValidator validator = NormalSqlCompiler.createSqlValidate(schema, Consts.DEFAULT_SCHEMA_NAME);
        return DataTypeUtils.getRelDataTypeFields(columnList, columnTypeList, validator);
    }

    public boolean isOrReplace() {
        return isOrReplace;
    }
}
