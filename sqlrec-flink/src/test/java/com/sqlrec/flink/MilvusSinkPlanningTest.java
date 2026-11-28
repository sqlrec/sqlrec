package com.sqlrec.flink;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MilvusSinkPlanningTest {
    private static final String INSERT = "INSERT INTO vectors "
            + "SELECT CAST(1 AS BIGINT), ARRAY[CAST(0.25 AS DOUBLE), CAST(0.5 AS DOUBLE)]";

    @Test
    void plannerBuildsTheMilvusSinkFromSqlDdl() {
        var environment = tableEnvironment();
        environment.executeSql(createTable(", 'collection'='rank_vectors', 'batch-size'='8'"));

        String plan = environment.explainSql(INSERT);

        assertTrue(plan.contains("\nSink(table=["), plan);
        assertTrue(plan.contains(".vectors]"), plan);
    }

    @Test
    void plannerRejectsMissingCollectionAndUnknownOptions() {
        var missing = tableEnvironment();
        missing.executeSql(createTable(""));
        var absentCollection = assertThrows(ValidationException.class, () -> missing.explainSql(INSERT));
        assertTrue(rootMessage(absentCollection).contains("collection"), absentCollection::toString);

        var unknown = tableEnvironment();
        unknown.executeSql(createTable(", 'collection'='rank_vectors', 'batch-siz'='8'"));
        var unsupported = assertThrows(ValidationException.class, () -> unknown.explainSql(INSERT));
        assertTrue(rootMessage(unsupported).contains("Unsupported options"), unsupported::toString);
        assertTrue(rootMessage(unsupported).contains("batch-siz"), unsupported::toString);
    }

    private static StreamTableEnvironment tableEnvironment() {
        return StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
    }

    private static String createTable(String options) {
        return "CREATE TEMPORARY TABLE vectors (id BIGINT, embedding ARRAY<DOUBLE>, "
                + "PRIMARY KEY (id) NOT ENFORCED) WITH ('connector'='milvus', "
                + "'url'='http://localhost:19530', 'database'='default', 'token'='test'" + options + ")";
    }

    private static String rootMessage(Throwable failure) {
        while (failure.getCause() != null) {
            failure = failure.getCause();
        }
        return failure.getMessage();
    }
}
