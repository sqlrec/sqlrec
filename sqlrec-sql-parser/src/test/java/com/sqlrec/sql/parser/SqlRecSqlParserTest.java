package com.sqlrec.sql.parser;

import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.dialect.AnsiSqlDialect;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.flink.sql.parser.ddl.SqlCreateTable;
import org.apache.flink.sql.parser.ddl.SqlSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlRecSqlParserTest {
    @Test
    void preservesLiteralConversionFailureWhenNeitherParserReportsAPosition() {
        SqlParseException error = assertThrows(SqlParseException.class,
                () -> SqlRecSqlParser.parse("SELECT 1e-2147483649"));
        assertInstanceOf(NumberFormatException.class, error.getCause());
    }

    @Test
    void parsesAndRoundTripsTypedCallArgumentsAndPartitionDefaults() throws Exception {
        for (String sql : new String[]{"CALL f(1, -2, 0.5, TRUE, 'text')",
                "CALL f(GET('count', 10), GET('enabled', false))",
                "CALL f(items) PARTITION BY items SIZE GET('size', 100)"}) {
            SqlCallSqlFunction call = assertInstanceOf(SqlCallSqlFunction.class, SqlRecSqlParser.parse(sql));
            SqlCallSqlFunction reparsed = assertInstanceOf(SqlCallSqlFunction.class,
                    SqlRecSqlParser.parse(call.toSqlString(AnsiSqlDialect.DEFAULT).getSql()));
            assertEquals(call.getInputTableList().size(), reparsed.getInputTableList().size());
        }
    }

    @Test
    void roundTripsGetWithOptionalDefault() throws Exception {
        for (String arguments : new String[]{"'callee'", "'callee', 'fallback'"}) {
            SqlCallSqlFunction call = assertInstanceOf(SqlCallSqlFunction.class,
                    SqlRecSqlParser.parse("CALL GET(" + arguments + ")()"));
            String sql = call.toSqlString(AnsiSqlDialect.DEFAULT).getSql();
            SqlCallSqlFunction reparsed = assertInstanceOf(SqlCallSqlFunction.class,
                    SqlRecSqlParser.parse(sql));
            assertEquals("callee", reparsed.getFuncNameVariable().getVariableName().getNlsString().getValue());
            assertEquals(arguments.contains(","), reparsed.getFuncNameVariable().hasDefaultValue());
        }
    }

    @Test
    void parsesStandardSqlWithDependencyFlinkParser() throws Exception {
        SqlNode node = SqlRecSqlParser.parse(
                "CREATE TABLE source_table(id BIGINT) WITH ('connector'='values')");

        assertInstanceOf(SqlCreateTable.class, node);
        assertEquals("org.apache.flink.sql.parser.ddl.SqlCreateTable", node.getClass().getName());
    }

    @Test
    void parsesSqlRecModelWithoutFlinkGrammarHelpers() throws Exception {
        SqlCreateModel model = assertInstanceOf(
                SqlCreateModel.class,
                SqlRecSqlParser.parse("""
                        CREATE MODEL rank_model(
                          id BIGINT,
                          genres ARRAY<STRING>
                        ) WITH ('model'='wide_and_deep')
                        """));

        assertEquals(2, model.getFieldList().size());
        assertInstanceOf(SqlRecColumnDeclaration.class, model.getFieldList().get(0));
        SqlRecColumnDeclaration collectionColumn = assertInstanceOf(
                SqlRecColumnDeclaration.class,
                model.getFieldList().get(1));
        assertInstanceOf(
                SqlRecCollectionTypeNameSpec.class,
                collectionColumn.getDataType().getTypeNameSpec());
        assertInstanceOf(SqlRecOption.class, model.getPropertyList().get(0));
    }

    @Test
    void roundTripsTrainingDataFilterAndBaseCheckpoint() throws Exception {
        var original = assertInstanceOf(SqlTrainModel.class, SqlRecSqlParser.parse(
                "TRAIN MODEL ranking CHECKPOINT='next' ON analytics.training_data "
                        + "WHERE price > 10 FROM 'baseline/v1' WITH ('epochs'='2')"));
        var train = assertInstanceOf(SqlTrainModel.class, SqlRecSqlParser.parse(SqlUnparseUtils.format(original)));

        assertEquals("ranking", train.getModelName().getSimple());
        assertEquals("next", stringLiteral(train.getCheckpoint()));
        assertEquals(List.of("analytics", "training_data"), train.getDataSource().names);
        assertEquals(SqlKind.GREATER_THAN, train.getWhereCondition().getKind());
        assertEquals("baseline/v1", stringLiteral(train.getExistingCheckpoint()));
        var epochs = assertInstanceOf(SqlRecOption.class, train.getPropertyList().get(0));
        assertEquals("epochs", stringLiteral(epochs.getKey()));
        assertEquals("2", stringLiteral(epochs.getValue()));
    }

    @Test
    void roundTripsExportWithFilteredDataAndAllowsCheckpointOnlyExport() throws Exception {
        var original = assertInstanceOf(SqlExportModel.class, SqlRecSqlParser.parse(
                "EXPORT MODEL ranking CHECKPOINT='v1' ON analytics.sample_data "
                        + "WHERE price >= 10 WITH ('batch_size'='8')"));
        var export = assertInstanceOf(SqlExportModel.class, SqlRecSqlParser.parse(SqlUnparseUtils.format(original)));

        assertEquals("v1", stringLiteral(export.getCheckpoint()));
        assertEquals(List.of("analytics", "sample_data"), export.getDataSource().names);
        assertEquals(SqlKind.GREATER_THAN_OR_EQUAL, export.getWhereCondition().getKind());
        var batchSize = assertInstanceOf(SqlRecOption.class, export.getPropertyList().get(0));
        assertEquals("batch_size", stringLiteral(batchSize.getKey()));
        assertEquals("8", stringLiteral(batchSize.getValue()));

        var checkpointOnly = assertInstanceOf(SqlExportModel.class, SqlRecSqlParser.parse(
                "EXPORT MODEL ranking CHECKPOINT='v1'"));
        assertNull(checkpointOnly.getDataSource());
        assertNull(checkpointOnly.getWhereCondition());
        assertEquals("v1", stringLiteral(assertInstanceOf(SqlExportModel.class,
                SqlRecSqlParser.parse(SqlUnparseUtils.format(checkpointOnly))).getCheckpoint()));
    }

    @Test
    void rejectsModelJobClausesThatDoNotBelongTogether() {
        for (String statement : List.of(
                "TRAIN MODEL ranking CHECKPOINT='v1' WHERE price > 0",
                "TRAIN MODEL ranking ON training_data",
                "EXPORT MODEL ranking CHECKPOINT='v1' FROM 'baseline'",
                "EXPORT MODEL ranking CHECKPOINT=1")) {
            assertThrows(SqlParseException.class, () -> SqlRecSqlParser.parse(statement), statement);
        }
    }

    private static String stringLiteral(SqlNode node) {
        return assertInstanceOf(SqlCharStringLiteral.class, node).getNlsString().getValue();
    }

    @Test
    void keepsFlinkSetAvailableInsideSqlRecIf() throws Exception {
        SqlIfCache conditional = assertInstanceOf(
                SqlIfCache.class,
                SqlRecSqlParser.parse("IF (SELECT TRUE) THEN (SET 'key'='value')"));

        assertInstanceOf(SqlSet.class, conditional.getThenClause());
    }

    @Test
    void prefersSqlRecCallForAmbiguousProcedureSyntax() throws Exception {
        SqlNode node = SqlRecSqlParser.parse("CALL rank_function(input_table)");

        assertInstanceOf(SqlCallSqlFunction.class, node);
        assertInstanceOf(SqlRecStatement.class, node);
    }

    @Test
    void keepsFlinkProcedureCallWhenSqlRecCallGrammarDoesNotMatch() throws Exception {
        SqlNode node = SqlRecSqlParser.parse("CALL standard_proc(1 + 2)");

        assertEquals(org.apache.calcite.sql.SqlKind.PROCEDURE_CALL, node.getKind());
    }

    @Test
    void exposesRealOperands() throws Exception {
        SqlCache cache = assertInstanceOf(
                SqlCache.class,
                SqlRecSqlParser.parse("CACHE TABLE cached_output AS SELECT 1"));

        assertEquals(List.of(cache.getTableName(), cache.getSource()), cache.getOperandList());
    }

    @Test
    void cacheCallRoundTripsWithItsOptions() throws Exception {
        var cache = assertInstanceOf(SqlCache.class, SqlRecSqlParser.parse(
                "CACHE TABLE cached_output AS CALL child_fun(input_table) "
                        + "LIKE FUNCTION 'shape' PARTITION BY input_table SIZE 10"));
        var reparsed = assertInstanceOf(SqlCache.class, SqlRecSqlParser.parse(SqlUnparseUtils.format(cache)));
        var call = assertInstanceOf(SqlCallSqlFunction.class, reparsed.getSource());

        assertEquals("cached_output", reparsed.getTableName().getSimple());
        assertEquals("child_fun", call.getFuncName().getSimple());
        assertEquals(SqlUnparseUtils.format(cache), SqlUnparseUtils.format(reparsed));
    }
}
