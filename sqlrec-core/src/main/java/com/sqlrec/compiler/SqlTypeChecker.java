package com.sqlrec.compiler;

import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.sql.parser.SqlAssert;
import com.sqlrec.sql.parser.SqlCache;
import com.sqlrec.sql.parser.SqlCallSqlFunction;
import com.sqlrec.sql.parser.SqlIfCache;
import com.sqlrec.sql.parser.SqlReturn;
import com.sqlrec.utils.NodeUtils;
import com.sqlrec.utils.SchemaUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.Table;
import org.apache.calcite.sql.*;
import org.apache.flink.sql.parser.ddl.SqlSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class SqlTypeChecker {
    private static final Logger log = LoggerFactory.getLogger(SqlTypeChecker.class);

    static boolean canCompileLocally(SqlNode node, CalciteSchema schema, String defaultSchema) {
        // A nested WITH also requires remote execution.
        return !NodeUtils.containsCte(node) && supportsLocalExecution(node, schema, defaultSchema);
    }

    private static boolean supportsLocalExecution(SqlNode node, CalciteSchema schema, String defaultSchema) {
        return switch (node) {
            case SqlReturn ignored -> true;
            case SqlCallSqlFunction ignored -> true;
            case SqlSet ignored -> true;
            case SqlCache cache -> cache.getSource() instanceof SqlCallSqlFunction
                    || isSqlTableRunnable(cache.getSource(), schema, defaultSchema);
            case SqlAssert assertion -> isSqlTableRunnable(assertion.getSelect(), schema, defaultSchema);
            case SqlIfCache conditional -> supportsLocalExecution(conditional.getCondition(), schema, defaultSchema)
                    && supportsLocalExecution(conditional.getThenClause(), schema, defaultSchema)
                    && (conditional.getElseClause() == null
                    || supportsLocalExecution(conditional.getElseClause(), schema, defaultSchema));
            case null -> false;
            default -> isCrudSql(node) && isSqlTableRunnable(node, schema, defaultSchema);
        };
    }

    private static boolean isCrudSql(SqlNode flinkSqlNode) {
        return flinkSqlNode instanceof SqlSelect
                || flinkSqlNode instanceof SqlInsert
                || flinkSqlNode instanceof SqlUpdate
                || flinkSqlNode instanceof SqlDelete
                || flinkSqlNode instanceof SqlOrderBy
                || isUnionSql(flinkSqlNode)
                || (flinkSqlNode instanceof SqlBasicCall call && switch (call.getKind()) {
                    case INTERSECT, EXCEPT, VALUES -> true;
                    default -> false;
                });
    }

    public static boolean isUnionSql(SqlNode flinkSqlNode) {
        return flinkSqlNode instanceof SqlBasicCall sqlBasicCall
                && sqlBasicCall.getOperator() instanceof SqlSetOperator sqlSetOperator
                && sqlSetOperator.getKind() == SqlKind.UNION;
    }

    public static boolean isSqlContainKvTable(SqlNode flinkSqlNode, CalciteSchema schema, String defaultSchema) {
        List<String> tableNames = NodeUtils.getTableFromSqlNode(flinkSqlNode);
        for (String tableName : tableNames) {
            Table table = SchemaUtils.getTableObj(schema, defaultSchema, tableName);
            if (table == null) {
                throw new RuntimeException("table " + tableName + " is not found");
            }
            if (table instanceof SqlRecKvTable) {
                return true;
            }
        }
        return false;
    }

    public static boolean isSqlTableRunnable(SqlNode flinkSqlNode, CalciteSchema schema, String defaultSchema) {
        List<String> tableNames = NodeUtils.getTableFromSqlNode(flinkSqlNode);
        for (String tableName : tableNames) {
            Table table = SchemaUtils.getTableObj(schema, defaultSchema, tableName);
            if (table == null) {
                log.error("table {} is not found", tableName);
                return false;
            }
            if (!(table instanceof SqlRecTable)) {
                return false;
            }
        }
        return true;
    }

}
