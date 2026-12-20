package com.sqlrec.flink;

import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.internal.utils.JsonRows;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.flink.sql.parser.ddl.SqlCreateFunction;
import org.apache.flink.sql.parser.impl.FlinkSqlParserImpl;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FlinkParserCompatibilityTest {
    @Test
    void standaloneParserAndIsolatedPlannerCanBothReadFunctionDeclarations() throws Exception {
        String sql = "CREATE TEMPORARY FUNCTION batch_call_service AS 'com.sqlrec.udf.udtf.BatchCallServiceUDTF'";
        SqlCreateFunction statement = (SqlCreateFunction) SqlParser.create(sql,
                SqlParser.config().withParserFactory(FlinkSqlParserImpl.FACTORY)).parseStmt();
        assertArrayEquals(new String[]{"BATCH_CALL_SERVICE"}, statement.getFunctionIdentifier());
        StreamTableEnvironment environment = StreamTableEnvironment.create(
                StreamExecutionEnvironment.getExecutionEnvironment());
        environment.executeSql(sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {"id", "'id'", "'id', id, 'name'"})
    void plannerRejectsIncompleteBatchCallServiceInputs(String inputArguments) {
        StreamTableEnvironment environment = StreamTableEnvironment.create(
                StreamExecutionEnvironment.getExecutionEnvironment());
        environment.executeSql("CREATE TEMPORARY FUNCTION batch_call_service AS "
                + "'com.sqlrec.udf.udtf.BatchCallServiceUDTF'");

        assertThrows(ValidationException.class, () -> environment.explainSql("SELECT r.double_array_map['embedding'] "
                + "FROM (VALUES (1), (2)) AS source(id), LATERAL TABLE(batch_call_service("
                + "'http://model/predict', 2, " + inputArguments + ")) AS r"));
    }

    @Test
    void plannerAcceptsNamedRowBatchCallServiceArguments() {
        StreamTableEnvironment environment = StreamTableEnvironment.create(
                StreamExecutionEnvironment.getExecutionEnvironment());
        environment.executeSql("CREATE TEMPORARY FUNCTION batch_call_service AS "
                + "'com.sqlrec.udf.udtf.BatchCallServiceUDTF'");

        String plan = environment.explainSql("SELECT r.double_map['weight'] "
                + "FROM (SELECT CAST(ROW(query, weight) AS ROW<query STRING, weight DOUBLE>) AS features "
                + "FROM (VALUES ('search', CAST(0.5 AS DOUBLE))) AS input(query, weight)) AS m, "
                + "LATERAL TABLE(batch_call_service('http://model/predict', 2, m.features)) AS r");

        assertTrue(plan.contains("batch_call_service"));
    }

    @Test
    void sharedSchemaConversionWorksWithTheBundledParser() {
        assertArrayEquals(new Object[]{Arrays.asList(0.25d, null), List.of("first", "2")},
                JsonRows.decode("{\"scores\":[0.25,null],\"names\":[\"first\",2]}",
                        List.of(new FieldSchema("scores", "ARRAY<FLOAT>"),
                                new FieldSchema("names", "ARRAY<STRING>"))));
    }
}
