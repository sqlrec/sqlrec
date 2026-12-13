package com.sqlrec.flink.connectors.redis;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RedisLookupPlanningTest {
    @Test
    void acceptsPrimaryKeyLookupWithComputedColumns() {
        var environment = tableEnvironment();

        String plan = environment.explainSql(lookup("p.id = r.id"));

        assertTrue(plan.contains("LookupJoin"), plan);
    }

    @Test
    void rejectsNonPrimaryKeyAndMultiColumnLookups() {
        var environment = tableEnvironment();

        for (String condition : new String[]{"p.id = r.item", "p.id = r.id AND p.item = r.item"}) {
            Throwable failure = assertThrows(RuntimeException.class,
                    () -> environment.explainSql(lookup(condition)), condition);
            while (failure.getCause() != null) {
                failure = failure.getCause();
            }
            var validation = assertInstanceOf(ValidationException.class, failure);
            assertTrue(validation.getMessage().contains("primary key 'id'"), validation::toString);
        }
    }

    private static StreamTableEnvironment tableEnvironment() {
        var environment = StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
        environment.executeSql("CREATE TEMPORARY TABLE items ("
                + "computed_item AS item + 1, id INT, item INT, PRIMARY KEY (id) NOT ENFORCED"
                + ") WITH ('connector' = 'redis', 'url' = 'redis://localhost:6379')");
        environment.executeSql("CREATE TEMPORARY VIEW probe AS "
                + "SELECT id, item, PROCTIME() AS pt FROM (VALUES (1, 2), (3, 4)) AS t(id, item)");
        return environment;
    }

    private static String lookup(String condition) {
        return "SELECT r.id, r.item, r.computed_item FROM probe AS p "
                + "LEFT JOIN items FOR SYSTEM_TIME AS OF p.pt AS r ON " + condition;
    }
}
