package com.sqlrec.compiler;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.internal.utils.JsonUtils;
import com.sqlrec.common.internal.utils.ResourceNames;
import com.sqlrec.common.internal.utils.SqlStatementUtils;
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
            String originalSql
    ) throws Exception {
        return tryCompileLocal(node, schema, defaultSchema, originalSql)
                .orElseThrow(() -> new Exception("sql is not compilable"));
    }

    /** Returns empty when local compilation is unsupported. Compilation errors propagate to the caller. */
    public Optional<BindableInterface> tryCompileLocal(
            SqlNode node,
            CalciteSchema schema,
            String defaultSchema,
            String originalSql
    ) throws Exception {
        if (!SqlTypeChecker.canCompileLocally(node, schema, defaultSchema)) {
            return Optional.empty();
        }

        BindableInterface bindable = ExecutionMetrics.measureCompile("statement",
                () -> compileRawSql(node, schema, defaultSchema, originalSql));
        String table = bindable.getCacheTableName();
        bindable.setName(StringUtils.isNotEmpty(table)
                ? table : SqlStatementUtils.firstWord(originalSql).toLowerCase(Locale.ROOT));
        return Optional.of(ProxyAllBindable.wrap(bindable));
    }

    private BindableInterface compileRawSql(
            SqlNode node,
            CalciteSchema schema,
            String defaultSchema,
            String originalSql
    ) throws Exception {
        BindableInterface bindable = switch (node) {
            case SqlReturn sqlReturn -> compileReturn(sqlReturn, schema, defaultSchema);
            case SqlCallSqlFunction call -> compileCall(call, schema);
            case SqlIfCache ifCache -> compileIf(ifCache, schema, defaultSchema);
            case SqlCache cache -> compileCache(cache, schema, defaultSchema);
            case SqlAssert assertion -> compileAssert(assertion, schema, defaultSchema);
            case SqlSet set -> getSetBindable(set);
            default -> NormalSqlCompiler.compile(node, schema, defaultSchema);
        };
        bindable.setSql(originalSql);
        return bindable;
    }

    private ReturnBindable compileReturn(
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
        var table = SchemaUtils.getTableObj(schema, tableName);
        if (table == null) {
            throw new Exception("return table not found: " + tableName);
        }
        if (!(table instanceof CacheTable cacheTable)) {
            throw new Exception("return table is not cache table");
        }
        return new ReturnBindable(tableName, cacheTable.getDataFields());
    }

    private CacheTableBindable compileCache(SqlCache cache, CalciteSchema schema, String defaultSchema) throws Exception {
        BindableInterface source = compileSource(cache.getSource(), schema, defaultSchema);
        return new CacheTableBindable(cache.getTableName().getSimple(), source);
    }

    private BindableInterface compileCall(SqlCallSqlFunction call, CalciteSchema schema) throws Exception {
        return FunctionProxyBindable.getFunctionBindable(call, schema, this);
    }

    private BindableInterface compileSource(SqlNode source, CalciteSchema schema, String defaultSchema) throws Exception {
        if (source instanceof SqlCallSqlFunction call) {
            if (call.isAsync()) {
                throw new IllegalArgumentException("CACHE and RETURN require a synchronous CALL");
            }
            return compileCall(call, schema);
        }
        return NormalSqlCompiler.compile(source, schema, defaultSchema);
    }

    private IfBindable compileIf(SqlIfCache stmt, CalciteSchema schema, String defaultSchema) throws Exception {
        var condition = NormalSqlCompiler.compile(stmt.getCondition(), schema, defaultSchema);
        var thenBranch = compileIfBranch(stmt.getThenClause(), schema, defaultSchema);
        var elseBranch = stmt.getElseClause() == null ? null
                : compileIfBranch(stmt.getElseClause(), schema, defaultSchema);
        var existingFields = elseBranch == null ? existingCacheFields(thenBranch, schema) : null;
        return new IfBindable(condition, thenBranch, elseBranch, stmt.isTimein(), existingFields);
    }

    private static List<RelDataTypeField> existingCacheFields(BindableInterface branch, CalciteSchema schema) {
        if (!(branch instanceof CacheTableBindable cache)) {
            return null;
        }
        CacheTable table = SchemaUtils.tryGetCacheTable(cache.getCacheTableName(), schema);
        return table == null ? null : table.getDataFields();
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

    private AssertBindable compileAssert(SqlAssert stmt, CalciteSchema schema, String defaultSchema) throws Exception {
        return new AssertBindable(NormalSqlCompiler.compile(stmt.getSelect(), schema, defaultSchema));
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
        ExecutionMetrics.recordFunctionLookup(cached != null);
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
        return ExecutionMetrics.measureCompile("function",
                () -> compileFunction(functionName, sqlList));
    }

    private SqlFunctionBindable compileFunction(String functionName, List<String> sqlList) throws Exception {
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

        if (!functionCompiler.isComplete()) {
            throw new RuntimeException("function define end without return");
        }
        SqlFunctionBindable compiled = functionCompiler.getFunctionBindable();
        if (!functionName.equals(compiled.getName())) {
            throw new RuntimeException("function name not match");
        }
        functionCache.put(functionName, compiled);
        return compiled;
    }

    public static SetBindable getSetBindable(SqlSet set) {
        SqlCharStringLiteral key = (SqlCharStringLiteral) set.getKey();
        SqlCharStringLiteral value = (SqlCharStringLiteral) set.getValue();
        return new SetBindable(SchemaUtils.getValueOfStringLiteral(key), SchemaUtils.getValueOfStringLiteral(value));
    }
}
