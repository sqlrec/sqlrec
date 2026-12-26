package com.sqlrec.executor;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.runtime.ExecuteContext;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.FunctionCompiler;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.db.MetadataQueryUtils;
import com.sqlrec.runtime.BindableInterface;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.schema.CacheManager;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.sql.parser.SqlCreateApi;
import com.sqlrec.sql.parser.SqlCreateSqlFunction;
import com.sqlrec.sql.parser.SqlDropSqlFunction;
import com.sqlrec.sql.parser.SqlDropApi;
import com.sqlrec.sql.parser.SqlFlush;
import com.sqlrec.sql.parser.SqlIfCache;
import com.sqlrec.sql.parser.SqlRecStatement;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.sql.parser.SqlReturn;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.sql.SqlNode;
import org.apache.flink.sql.parser.ddl.SqlCreateTable;
import org.apache.flink.sql.parser.ddl.SqlCreateTableAs;
import org.apache.flink.sql.parser.ddl.SqlDropTable;
import org.apache.flink.sql.parser.ddl.SqlAlterTable;
import org.apache.flink.sql.parser.ddl.SqlAlterTableRename;
import org.apache.flink.sql.parser.ddl.SqlCreateDatabase;
import org.apache.flink.sql.parser.ddl.SqlAlterDatabase;
import org.apache.flink.sql.parser.ddl.SqlDropDatabase;
import org.apache.flink.sql.parser.ddl.SqlCreateFunction;
import org.apache.flink.sql.parser.ddl.SqlAlterFunction;
import org.apache.flink.sql.parser.ddl.SqlDropFunction;
import org.apache.flink.sql.parser.ddl.SqlReplaceTableAs;
import org.apache.flink.sql.parser.ddl.SqlUseCatalog;
import org.apache.flink.sql.parser.ddl.SqlUseDatabase;
import org.apache.flink.sql.parser.ddl.SqlSet;
import org.apache.flink.sql.parser.ddl.SqlReset;
import com.sqlrec.utils.SchemaUtils;
import com.sqlrec.utils.ExecutorServiceUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Coordinates parsing, routing and execution of one SQL session. */
public class SqlExecutor {
    private static final Logger logger = LoggerFactory.getLogger(SqlExecutor.class);
    private static final String MESSAGE_FIELD = "msg";
    private static final String DDL_DISABLED_MESSAGE = "DDL is disabled in SQL file metadata mode; "
            + "set SQL_SCHEMA_DDL_ENABLED=true before startup to allow in-memory changes";

    private final ExecuteContextImpl context;
    private final boolean fileMode;
    private final boolean ddlEnabled;
    private String defaultSchema;
    private FunctionCompiler functionCompiler;
    private final LinkedHashMap<String, String> sessionSettings = new LinkedHashMap<>();

    public SqlExecutor() {
        fileMode = SqlRecConfigs.isFileSystemMetadata();
        ddlEnabled = !fileMode || SqlRecConfigs.SQL_SCHEMA_DDL_ENABLED.getValue();
        context = new ExecuteContextImpl(CalciteSchemaFactory.createCalciteSchema());
        defaultSchema = Consts.DEFAULT_SCHEMA_NAME;
    }

    public void setExecuteParams(Map<String, String> params) {
        if (params != null) {
            params.forEach(context::setVariable);
        }
    }

    public ExecuteContext getExecuteContext() {
        return context;
    }

    public String getDefaultSchema() {
        return defaultSchema;
    }

    public synchronized Map<String, String> getSessionSettings() {
        return new LinkedHashMap<>(sessionSettings);
    }

    /** Called only after a forwarded RESET has completed successfully. */
    public synchronized void resetSessionSettings(String key) {
        if (key == null) {
            sessionSettings.keySet().forEach(setting -> context.setVariable(setting, null));
            sessionSettings.clear();
        } else if (sessionSettings.remove(key) != null) {
            context.setVariable(key, null);
        }
    }

    public synchronized SqlProcessResult executeSqlAsync(String sql) throws Exception {
        return executeSqlAsync(parseStatement(sql), sql);
    }

    /** Checks that a batch did not end in the middle of a SQL function definition. */
    public synchronized void requireCompleteFunctionDefinition() {
        if (functionCompiler != null) {
            throw new IllegalStateException("SQL function not terminated with RETURN statement");
        }
    }

    /** Parses a statement in this session, abandoning an unfinished function on error. */
    public synchronized SqlNode parseStatement(String sql) throws Exception {
        try {
            return SqlRecSqlParser.parse(sql);
        } catch (Exception failure) {
            functionCompiler = null;
            throw failure;
        }
    }

    /** Executes a parsed statement; null means it requires the remote route. */
    public synchronized SqlProcessResult executeSqlAsync(SqlNode node, String sql) throws Exception {
        checkDdlPermission(node);
        SqlProcessResult function = tryCompileFunction(node, sql);
        if (function != null) {
            return function;
        }
        validateSupportedStatement(node);
        if (isMetadataDdl(node)) {
            return executeMetadataDdl(node);
        }

        // A bare SET or RESET goes directly to the Gateway, even in file mode.
        return switch (node) {
            case SqlUseDatabase command -> useDatabase(command);
            case SqlSet set -> setSessionVariable(set);
            case SqlReset ignored -> null;
            case SqlFlush ignored -> flushCaches();
            default -> executeStatement(node, sql);
        };
    }

    private void checkDdlPermission(SqlNode node) {
        if (!ddlEnabled && (node instanceof SqlCreateSqlFunction || isMetadataDdl(node) || isLocalResourceDdl(node))) {
            throw new UnsupportedOperationException(DDL_DISABLED_MESSAGE);
        }
    }

    private static void validateSupportedStatement(SqlNode node) {
        // Schema inference can invoke a Java function while compiling a RETURN CALL.
        if (node instanceof SqlReturn) {
            throw new IllegalArgumentException("return statement must execute inside a SQL function");
        }
        if (node instanceof SqlIfCache conditional) {
            validateSupportedStatement(conditional.getThenClause());
            validateSupportedStatement(conditional.getElseClause());
        }
        if (node instanceof SqlUseCatalog) {
            throw new UnsupportedOperationException("USE CATALOG is not supported; SQLRec uses the configured Hive catalog");
        }
        if ((node instanceof SqlCreateTable create && create.isTemporary())
                || (node instanceof SqlReplaceTableAs replace && replace.isTemporary())) {
            throw new UnsupportedOperationException("Creating temporary tables is not supported");
        }
    }

    private static SqlProcessResult flushCaches() {
        CacheManager.invalidateAll();
        return message("all caches flushed");
    }

    private SqlProcessResult executeStatement(SqlNode node, String sql) throws Exception {
        var result = new ResourceQueryExecutor(MetadataAccessFactory.getInstance(), context.getSchema())
                .execute(node, defaultSchema);
        if (result != null) {
            return result;
        }
        var localPlan = new CompileManager().tryCompileLocal(node, context.getSchema(), defaultSchema, sql);
        if (localPlan.isPresent()) {
            return executeLocal(localPlan.get());
        }
        return executeResourceOrForward(node);
    }

    private SqlProcessResult executeResourceOrForward(SqlNode node) throws Exception {
        if (fileMode && !isLocalResourceDdl(node)) {
            throw new UnsupportedOperationException("SQL is not supported in SQL file metadata mode: "
                    + node.getClass().getSimpleName());
        }

        var result = new ResourceCommandExecutor(MetadataAccessFactory.getInstance())
                .execute(node, defaultSchema);
        if (result == null && node instanceof SqlRecStatement) {
            throw new UnsupportedOperationException("SQLRec statement cannot execute locally and cannot be forwarded to Flink");
        }
        return result;
    }

    private SqlProcessResult executeMetadataDdl(SqlNode node) throws Exception {
        MetadataAccess metadata = MetadataAccessFactory.getInstance();
        try {
            metadata.executeMetadataDdl(node, defaultSchema);
            applyMetadataDdlChanges(node, metadata);
        } finally {
            // An HMS write may have committed; this refresh retains unchanged table objects.
            CacheManager.invalidateMetadata();
        }
        return message("metadata DDL completed");
    }

    private void applyMetadataDdlChanges(SqlNode node, MetadataAccess metadata) {
        if (node instanceof SqlCreateDatabase create) {
            String database = MetadataQueryUtils.databaseName(create.fullDatabaseName(), defaultSchema);
            CalciteSchemaFactory.addDatabase(context.getSchema(), metadata, database);
        } else if (node instanceof SqlDropDatabase drop) {
            String database = MetadataQueryUtils.databaseName(drop.fullDatabaseName(), defaultSchema);
            CalciteSchemaFactory.removeDatabase(context.getSchema(), database);
        } else if (node instanceof SqlDropTable drop) {
            var path = MetadataQueryUtils.objectPath(drop.fullTableName(), defaultSchema);
            CalciteSchemaFactory.evictTable(path.getDatabaseName(), path.getObjectName());
        } else if (node instanceof SqlAlterTableRename rename) {
            var path = MetadataQueryUtils.objectPath(rename.fullTableName(), defaultSchema);
            CalciteSchemaFactory.evictTable(path.getDatabaseName(), path.getObjectName());
        }
    }

    private SqlProcessResult useDatabase(SqlUseDatabase command) throws Exception {
        List<String> names = command.getDatabaseName().names;
        if (names.size() > 2 || names.size() == 2 &&
                !Consts.HIVE_CATALOG_NAME.equals(names.get(0))) {
            throw new IllegalArgumentException("database catalog is not configured: " + command.getDatabaseName());
        }
        String database = names.getLast();
        if (MetadataAccessFactory.getInstance().getDatabases().stream().noneMatch(database::equalsIgnoreCase)) {
            throw new IllegalArgumentException("database not exists: " + database);
        }
        defaultSchema = database;
        return message("database changed to " + defaultSchema);
    }

    private SqlProcessResult setSessionVariable(SqlSet set) {
        if (set.getKey() == null || set.getValue() == null) {
            // Listing Flink's full configuration remains a Gateway operation.
            return null;
        }
        String key = SchemaUtils.getValueOfStringLiteral(set.getKey());
        String value = SchemaUtils.getValueOfStringLiteral(set.getValue());
        context.setVariable(key, value);
        sessionSettings.put(key, value);
        return message("setting saved in SQLRec session; Flink settings apply before the next remote operation");
    }

    public CacheTable executeSql(String sql) throws Exception {
        SqlProcessResult result = executeSqlAsync(sql);
        if (result == null) {
            throw new RuntimeException("cannot exec sql: " + sql);
        }
        if (!result.isCompleted()) {
            waitForCompletion(result, sql);
        }
        return new CacheTable("result", result.takeRows(), result.getFields());
    }

    private SqlProcessResult executeLocal(BindableInterface bindable) {
        Enumerable<Object[]> rows = bindable.bind(context);
        return rows == null
                ? message("sql run success without output")
                : SqlProcessResult.of(rows, bindable.getReturnDataFields());
    }

    private SqlProcessResult tryCompileFunction(SqlNode node, String sql) throws Exception {
        try {
            if (functionCompiler != null) {
                functionCompiler.compile(node, sql);
                if (!functionCompiler.isComplete()) {
                    return message("add a sql to function");
                }
                ResourceCommandExecutor.saveSqlFunction(MetadataAccessFactory.getInstance(), functionCompiler);
                functionCompiler = null;
                return message("function compile success");
            }
            if (node instanceof SqlCreateSqlFunction) {
                functionCompiler = new FunctionCompiler(null, null);
                functionCompiler.compile(node, sql);
                return message("start compile function");
            }
            return null;
        } catch (Exception exception) {
            functionCompiler = null;
            logger.error("compile function error: " + exception.getMessage(), exception);
            throw exception;
        }
    }

    private static boolean isMetadataDdl(SqlNode node) {
        // CTAS/RTAS require an execution engine and are left to the remote route.
        if (node instanceof SqlCreateTableAs || node instanceof SqlReplaceTableAs) {
            return false;
        }
        if (node instanceof SqlCreateTable create) {
            return !create.isTemporary();
        }
        if (node instanceof SqlDropTable drop) {
            return !drop.isTemporary();
        }
        if (node instanceof SqlCreateFunction create) {
            return !create.isTemporary() && !create.isSystemFunction();
        }
        if (node instanceof SqlAlterFunction alter) {
            return !alter.isTemporary() && !alter.isSystemFunction();
        }
        if (node instanceof SqlDropFunction drop) {
            return !drop.isTemporary() && !drop.isSystemFunction();
        }
        return node instanceof SqlAlterTable || node instanceof SqlCreateDatabase
                || node instanceof SqlAlterDatabase || node instanceof SqlDropDatabase;
    }

    private static boolean isLocalResourceDdl(SqlNode node) {
        return node instanceof SqlCreateApi || node instanceof SqlDropApi || node instanceof SqlDropSqlFunction;
    }

    private static void waitForCompletion(SqlProcessResult result, String sql)
            throws InterruptedException {
        long timeout = SqlRecConfigs.SQL_SYNC_EXECUTE_TIMEOUT.getValue();
        long start = System.nanoTime();
        logger.info("executeSql start, timeout: {}ms, sql: {}", timeout, sql);
        try {
            result.awaitCompletion(timeout);
        } catch (TimeoutException failure) {
            throw new RuntimeException("sql execution timeout after " + timeout + "ms", failure);
        } catch (ExecutionException failure) {
            throw new RuntimeException("SQL operation failed", ExecutorServiceUtils.unwrap(failure));
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw failure;
        }
        logger.info("executeSql completed in {}ms, sql: {}",
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start), sql);
    }

    private static SqlProcessResult message(String text) {
        return SqlProcessResult.msg(text, MESSAGE_FIELD);
    }
}
