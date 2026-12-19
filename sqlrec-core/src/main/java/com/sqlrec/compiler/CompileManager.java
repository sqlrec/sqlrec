package com.sqlrec.compiler;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.utils.JsonUtils;
import com.sqlrec.common.utils.ResourceNames;
import com.sqlrec.common.utils.SqlStatementUtils;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.entity.SqlFunction;
import com.sqlrec.runtime.*;
import com.sqlrec.sql.parser.SqlAssert;
import com.sqlrec.sql.parser.SqlCache;
import com.sqlrec.sql.parser.SqlCallSqlFunction;
import com.sqlrec.sql.parser.SqlIfCache;
import com.sqlrec.sql.parser.SqlReturn;
import com.sqlrec.sql.parser.SqlUnparseUtils;
import com.sqlrec.utils.SchemaUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.sql.parser.ddl.SqlSet;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

public class CompileManager {
    private final List<String> compilingSqlFunctions = new ArrayList<>();
    private final Cache<String, SqlFunctionBindable> functionCache;

    public CompileManager() {
        this(SqlFunctionCache.getCache());
    }

    CompileManager(Cache<String, SqlFunctionBindable> functionCache) {
        this.functionCache = functionCache;
    }

    public BindableInterface compileSql(
            SqlNode node,
            CalciteSchema schema,
            String defaultSchema,
            String originSql
    ) throws Exception {
        return tryCompileLocal(node, schema, defaultSchema, originSql)
                .orElseThrow(() -> new Exception("sql is not compilable"));
    }

    /** Returns empty when local compilation is unsupported. Compilation errors propagate to the caller. */
    public Optional<BindableInterface> tryCompileLocal(
            SqlNode node,
            CalciteSchema schema,
            String defaultSchema,
            String originSql
    ) throws Exception {
        if (!SqlTypeChecker.canCompileLocally(node, schema, defaultSchema)) {
            return Optional.empty();
        }

        BindableInterface bindable = compileRawSql(node, schema, defaultSchema, originSql);
        String table = bindable.getCacheTableName();
        bindable.setName(StringUtils.isNotEmpty(table)
                ? table : SqlStatementUtils.firstWord(originSql).toLowerCase(Locale.ROOT));
        return Optional.of(ProxyAllBindable.wrap(bindable));
    }

    private BindableInterface compileRawSql(
            SqlNode node,
            CalciteSchema schema,
            String defaultSchema,
            String originSql
    ) throws Exception {
        BindableInterface bindable = switch (node) {
            case SqlReturn sqlReturn -> getReturnBindable(sqlReturn, schema, defaultSchema);
            case SqlCallSqlFunction call -> FunctionProxyBindable.getFunctionBindable(call, schema, this);
            case SqlIfCache ifCache -> getIfBindable(ifCache, schema, defaultSchema);
            case SqlCache cache -> getCacheBindable(cache, schema, defaultSchema);
            case SqlAssert assertion -> getAssertBindable(assertion, schema, defaultSchema);
            case SqlSet set -> getSetBindable(set);
            default -> NormalSqlCompiler.getNormalSqlBindable(SqlUnparseUtils.format(node), schema, defaultSchema);
        };
        bindable.setSql(originSql);
        return bindable;
    }

    private BindableInterface getReturnBindable(
            SqlReturn sqlReturn,
            CalciteSchema schema,
            String defaultSchema
    ) throws Exception {
        return switch (sqlReturn.getSource()) {
            case null -> new ReturnBindable();
            case SqlIdentifier table -> compileTableReturn(table.getSimple(), schema);
            case SqlNode source -> new ReturnBindable(compileSource(source, schema, defaultSchema));
        };
    }

    private ReturnBindable compileTableReturn(String tableName, CalciteSchema schema) throws Exception {
        CalciteSchema.TableEntry tableEntry = schema.getTable(tableName, false);
        if (tableEntry == null) {
            throw new Exception("return table not found: " + tableName);
        }
        if (!(tableEntry.getTable() instanceof CacheTable cacheTable)) {
            throw new Exception("return table is not cache table");
        }
        return new ReturnBindable(tableName, cacheTable.getDataFields());
    }

    private BindableInterface getCacheBindable(SqlCache cache, CalciteSchema schema, String defaultSchema) throws Exception {
        BindableInterface source = compileSource(cache.getSource(), schema, defaultSchema);
        return new CacheTableBindable(cache.getTableName().getSimple(), source);
    }

    private BindableInterface compileSource(SqlNode source, CalciteSchema schema, String defaultSchema) throws Exception {
        if (source instanceof SqlCallSqlFunction call) {
            if (call.isAsync()) {
                throw new IllegalArgumentException("CACHE and RETURN require a synchronous CALL");
            }
            return FunctionProxyBindable.getFunctionBindable(call, schema, this);
        }
        return NormalSqlCompiler.getNormalSqlBindable(SqlUnparseUtils.format(source), schema, defaultSchema);
    }

    private BindableInterface getIfBindable(
            SqlIfCache ifCache,
            CalciteSchema schema,
            String defaultSchema
    ) throws Exception {
        SqlNode conditionNode = ifCache.getCondition();
        SqlNode thenClause = ifCache.getThenClause();
        SqlNode elseClause = ifCache.getElseClause();
        boolean timein = ifCache.isTimein();

        CalciteBindable conditionBindable = NormalSqlCompiler.getNormalSqlBindable(
                SqlUnparseUtils.format(conditionNode), schema, defaultSchema
        );

        BindableInterface thenBindable = compileIfBranch(thenClause, schema, defaultSchema);

        BindableInterface elseBindable = null;
        List<RelDataTypeField> existingCacheFields = null;
        if (elseClause != null) {
            elseBindable = compileIfBranch(elseClause, schema, defaultSchema);
        } else if (thenBindable instanceof CacheTableBindable thenCache) {
            CacheTable table = SchemaUtils.tryGetCacheTable(thenCache.getCacheTableName(), schema);
            if (table != null) {
                existingCacheFields = table.getDataFields();
            }
        }

        return new IfBindable(conditionBindable, thenBindable, elseBindable, timein, existingCacheFields);
    }

    private BindableInterface compileIfBranch(
            SqlNode branch,
            CalciteSchema schema,
            String defaultSchema
    ) throws Exception {
        // IF assembly relies on the concrete branch type for validation and cache-table handling.
        // Only the completed IF node is exposed as an executable proxy.
        return compileRawSql(branch, schema, defaultSchema, SqlUnparseUtils.format(branch));
    }

    private BindableInterface getAssertBindable(SqlAssert assertStmt, CalciteSchema schema, String defaultSchema) throws Exception {
        SqlNode select = assertStmt.getSelect();
        BindableInterface selectBindable = NormalSqlCompiler.getNormalSqlBindable(
                SqlUnparseUtils.format(select), schema, defaultSchema);
        return new AssertBindable(selectBindable);
    }

    public SqlFunctionBindable requireSqlFunction(String functionName) throws Exception {
        var function = findSqlFunction(functionName);
        if (function == null) {
            throw new IllegalArgumentException("SQL function not found: " + ResourceNames.normalize(functionName));
        }
        return function;
    }

    /** Only a missing definition returns null. Lookup and compilation failures propagate. */
    public SqlFunctionBindable findSqlFunction(String functionName) throws Exception {
        String name = ResourceNames.normalize(functionName);
        SqlFunctionBindable cached = functionCache.getIfPresent(name);
        if (cached == null) {
            return compileStoredSqlFunction(name);
        }

        if (functionCache instanceof LoadingCache<String, SqlFunctionBindable> loadingCache) {
            return loadingCache.get(name);
        }
        return cached;
    }

    private SqlFunctionBindable compileStoredSqlFunction(String functionName) throws Exception {
        MetadataAccess db = MetadataAccessFactory.getInstance();
        SqlFunction sqlFunction = db.getSqlFunction(functionName);
        if (sqlFunction == null) {
            return null;
        }
        List<String> sqlList = JsonUtils.parseStringList(sqlFunction.getSqlList());
        return compileAndCacheSqlFunction(functionName, sqlList);
    }

    public SqlFunctionBindable compileSqlFunction(String functionName, List<String> sqlList) throws Exception {
        return compileAndCacheSqlFunction(ResourceNames.normalize(functionName), sqlList);
    }

    private SqlFunctionBindable compileAndCacheSqlFunction(
            String functionName,
            List<String> sqlList
    ) throws Exception {
        if (compilingSqlFunctions.contains(functionName)) {
            throw new Exception("circular dependency: " + functionName + " trace: "
                    + String.join("->", compilingSqlFunctions));
        }

        compilingSqlFunctions.add(functionName);
        FunctionCompiler functionCompiler;
        try {
            functionCompiler = new FunctionCompiler(null, this);
            functionCompiler.compileAllSql(sqlList);
        } finally {
            compilingSqlFunctions.removeLast();
        }

        if (functionCompiler.isFunctionCompileFinish()) {
            SqlFunctionBindable compiled = functionCompiler.getFunctionBindable();
            if (!functionName.equals(compiled.getName())) {
                throw new RuntimeException("function name not match");
            }
            functionCache.put(functionName, compiled);
            return compiled;
        }
        throw new RuntimeException("function define end without return");
    }

    public static SetBindable getSetBindable(SqlSet set) {
        SqlCharStringLiteral key = (SqlCharStringLiteral) set.getKey();
        SqlCharStringLiteral value = (SqlCharStringLiteral) set.getValue();
        return new SetBindable(SchemaUtils.getValueOfStringLiteral(key), SchemaUtils.getValueOfStringLiteral(value));
    }
}
