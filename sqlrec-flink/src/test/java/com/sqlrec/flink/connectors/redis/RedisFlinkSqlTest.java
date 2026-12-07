package com.sqlrec.flink.connectors.redis;

import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.connectors.redis.client.BaseRedisWrapper;
import com.sqlrec.connectors.redis.client.RedisClusterWrapper;
import com.sqlrec.connectors.redis.client.RedisWrapper;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag("integration")
class RedisFlinkSqlTest {
    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = new MiniClusterExtension();

    private BaseRedisWrapper<?, ?> cleanupClient;
    private String keyPrefix;
    private List<String> writtenKeys;

    enum Mode {
        SINGLE(30017), CLUSTER(30040);

        final int port;

        Mode(int port) {
            this.port = port;
        }
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void jsonLookupPreservesTypesAndUnmatchedRows(Mode mode) throws Exception {
        var env = createTableEnv();
        String table = createRedisTable(env, mode, "id BIGINT, name STRING, score DOUBLE, active BOOLEAN, "
                + "tags ARRAY<STRING>, note STRING, price DECIMAL(8, 2), weight FLOAT", "id", "'data-structure' = 'json'",
                "1", "2");
        env.executeSql("INSERT INTO " + table + " VALUES "
                + "(1, '电影', 3.125, TRUE, ARRAY['red', 'blue'], 'shown', 12.34, CAST(0.5 AS FLOAT)), "
                + "(2, 'Bob', -0.5, FALSE, ARRAY['green'], CAST(NULL AS STRING), 0.00, CAST(-0.25 AS FLOAT))")
                .await();
        probe(env, "BIGINT", "(1), (2), (999), (CAST(NULL AS BIGINT))");

        assertRows(lookup(env, table, "LEFT JOIN", "id",
                        "p.id, r.name, r.score, r.active, r.tags, r.note, r.price, r.weight"),
                Row.of(1L, "电影", 3.125d, true, new String[]{"red", "blue"}, "shown", new BigDecimal("12.34"), 0.5f),
                Row.of(2L, "Bob", -0.5d, false, new String[]{"green"}, null, new BigDecimal("0.00"), -0.25f),
                Row.of(999L, null, null, null, null, null, null, null),
                Row.of(null, null, null, null, null, null, null, null));
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void sinkAndLookupRoundTripNumericArraysAndNullShapes(Mode mode) throws Exception {
        var stream = StreamExecutionEnvironment.getExecutionEnvironment();
        stream.setParallelism(1);
        var env = StreamTableEnvironment.create(stream);
        String table = createRedisTable(env, mode,
                "id BIGINT, ints ARRAY<INT>, longs ARRAY<BIGINT>, weights ARRAY<FLOAT>, scores ARRAY<DOUBLE>",
                "id", "'data-structure' = 'json'", "1", "2", "3");
        var source = stream.fromCollection(List.of(
                Row.of(1L, new Integer[]{7, null}, new Long[]{9007199254740993L, null},
                        new Float[]{1.25f, null}, new Double[]{-2.5d, null}),
                Row.of(2L, new Integer[0], new Long[0], new Float[0], new Double[0]),
                Row.of(3L, null, null, null, null)),
                Types.ROW_NAMED(new String[]{"id", "ints", "longs", "weights", "scores"},
                        Types.LONG, Types.OBJECT_ARRAY(Types.INT), Types.OBJECT_ARRAY(Types.LONG),
                        Types.OBJECT_ARRAY(Types.FLOAT), Types.OBJECT_ARRAY(Types.DOUBLE)));
        env.createTemporaryView("numeric_input", env.fromDataStream(source));
        env.executeSql("INSERT INTO " + table + " SELECT * FROM numeric_input").await();
        probe(env, "BIGINT", "(1), (2), (3)");
        assertRows(lookup(env, table, "JOIN", "id", "p.id, r.ints, r.longs, r.weights, r.scores"),
                Row.of(1L, new Integer[]{7, null}, new Long[]{9007199254740993L, null},
                        new Float[]{1.25f, null}, new Double[]{-2.5d, null}),
                Row.of(2L, new Integer[0], new Long[0], new Float[0], new Double[0]),
                Row.of(3L, null, null, null, null));
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void listLookupKeepsAllRetainedRows(Mode mode) throws Exception {
        var env = createTableEnv();
        String table = createRedisTable(env, mode, "id BIGINT, movie_id BIGINT, event_time BIGINT", "id",
                "'data-structure' = 'list', 'max-list-size' = '3', 'batch-size' = '2'", "1");
        env.executeSql("INSERT INTO " + table + " VALUES (1, 2001, 1700000000), (1, 2002, 1700000001), "
                + "(1, 2003, 1700000002), (1, 2004, 1700000003)").await();
        probe(env, "BIGINT", "(1), (2)");

        assertRows(lookup(env, table, "JOIN", "id", "r.id, r.movie_id, r.event_time"),
                Row.of(1L, 2002L, 1700000001L), Row.of(1L, 2003L, 1700000002L), Row.of(1L, 2004L, 1700000003L));
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void retractStreamDeletesOnlyTheRetractedKey(Mode mode) throws Exception {
        var stream = StreamExecutionEnvironment.getExecutionEnvironment();
        stream.setParallelism(1);
        var env = StreamTableEnvironment.create(stream);
        String table = createRedisTable(env, mode, "id BIGINT, gender STRING, age BIGINT", "id",
                "'data-structure' = 'json', 'batch-size' = '10', 'flush-interval' = '1'", "1", "2", "3");
        var changelog = stream.fromElements(
                Row.ofKind(RowKind.INSERT, 1L, "F", 24L),
                Row.ofKind(RowKind.INSERT, 2L, "M", 32L),
                Row.ofKind(RowKind.INSERT, 3L, "F", 18L),
                Row.ofKind(RowKind.DELETE, 2L, "M", 32L));
        env.fromChangelogStream(changelog).executeInsert(table).await();
        probe(env, "BIGINT", "(1), (2), (3)");

        assertRows(lookup(env, table, "JOIN", "id", "p.id, r.gender, r.age"),
                Row.of(1L, "F", 24L), Row.of(3L, "F", 18L));
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void stringCodecFlushesFullAndPartialBatches(Mode mode) throws Exception {
        var env = createTableEnv();
        String table = createRedisTable(env, mode, "id BIGINT, name STRING", "id",
                "'data-structure' = 'string', 'batch-size' = '2', 'flush-interval' = '1'", "1", "2", "3");
        env.executeSql("INSERT INTO " + table + " VALUES (1, 'Alice'), (2, '电影'), (3, '')").await();
        probe(env, "BIGINT", "(1), (2), (3)");

        assertRows(lookup(env, table, "JOIN", "id", "p.id, r.name"),
                Row.of(1L, "Alice"), Row.of(2L, "电影"), Row.of(3L, ""));
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void protobufSinkAndLookupRoundTrip(Mode mode) throws Exception {
        var env = createTableEnv();
        String table = createRedisTable(env, mode, "`value` STRING", "`value`",
                "'data-structure' = 'json', 'format' = 'protobuf', "
                        + "'protobuf.message-class-name' = 'com.google.protobuf.StringValue'", "电影", "é");
        env.executeSql("INSERT INTO " + table + " VALUES ('电影'), ('é')").await();
        probe(env, "STRING", "('电影'), ('é'), ('missing')");

        assertRows(lookup(env, table, "JOIN", "`value`", "p.id, r.`value`"),
                Row.of("电影", "电影"), Row.of("é", "é"));
    }

    private static StreamTableEnvironment createTableEnv() {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        return StreamTableEnvironment.create(env);
    }

    @AfterEach
    void deleteFixtureKeys() {
        if (cleanupClient == null) {
            return;
        }
        assertAll("Redis fixture cleanup", writtenKeys.stream().map(key -> () ->
                cleanupClient.del((keyPrefix + key).getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS)));
    }

    private String createRedisTable(StreamTableEnvironment env, Mode mode, String columns, String key,
                                    String options, String... fixtureKeys) {
        String name = "redis_test_" + UUID.randomUUID().toString().replace("-", "");
        String url = "redis://" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":" + mode.port + "/0";
        env.executeSql(String.format(
                "CREATE TABLE %s (%s, PRIMARY KEY (%s) NOT ENFORCED) WITH (\n"
                        + "    'connector' = 'redis', 'url' = '%s',\n"
                        + "    'redis-mode' = '%s', 'ttl' = '1200', %s\n"
                        + ")", name, columns, key, url,
                mode.name().toLowerCase(Locale.ROOT), options));
        keyPrefix = env.getCurrentDatabase() + ":" + name + ":";
        writtenKeys = List.of(fixtureKeys);
        cleanupClient = mode == Mode.CLUSTER ? new RedisClusterWrapper() : new RedisWrapper();
        cleanupClient.open(url);
        return name;
    }

    private static void probe(StreamTableEnvironment env, String type, String values) {
        env.executeSql(String.format(
                "CREATE TEMPORARY VIEW probe AS\n"
                        + "SELECT CAST(id AS %s) AS id, PROCTIME() AS proctime FROM (VALUES %s) AS t(id)", type, values));
    }

    private static TableResult lookup(StreamTableEnvironment env, String table, String join, String key,
                                      String projection) {
        return env.executeSql(String.format("SELECT %s FROM probe p %s %s FOR SYSTEM_TIME AS OF p.proctime AS r "
                + "ON p.id = r.%s", projection, join, table, key));
    }

    private static void assertRows(TableResult result, Row... expected) throws Exception {
        var actual = new ArrayList<Row>();
        try (var rows = result.collect()) {
            rows.forEachRemaining(actual::add);
        }
        var rowCounts = Collectors.groupingBy(Function.<Row>identity(), Collectors.counting());
        assertEquals(List.of(expected).stream().collect(rowCounts), actual.stream().collect(rowCounts));
    }
}
