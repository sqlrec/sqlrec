package com.sqlrec.flink.connectors.redis;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.connectors.redis.calcite.RedisCalciteTable;
import com.sqlrec.connectors.redis.client.BaseRedisWrapper;
import com.sqlrec.connectors.redis.client.RedisClusterWrapper;
import com.sqlrec.connectors.redis.client.RedisWrapper;
import com.sqlrec.connectors.redis.config.RedisConfig;
import com.sqlrec.connectors.redis.proto.RedisAllTypes;
import com.sqlrec.runtime.ExecuteContextImpl;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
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

    @Test
    void temporalValuesSurviveFlinkInsertAndLookupByTimestamp() throws Exception {
        var env = createTableEnv();
        String table = createRedisTable(env, Mode.SINGLE,
                "event_time TIMESTAMP(3), day_value DATE, zoned_time TIMESTAMP_LTZ(3)",
                "event_time", "'data-structure' = 'json'", "-877");
        env.executeSql("INSERT INTO " + table + " VALUES (TIMESTAMP '1969-12-31 23:59:59.123', "
                + "DATE '1969-12-31', TO_TIMESTAMP_LTZ(CAST(-877 AS BIGINT), 3))").await();
        probe(env, "TIMESTAMP(3)", "(TIMESTAMP '1969-12-31 23:59:59.123')");

        assertRows(lookup(env, table, "JOIN", "event_time", "r.day_value, r.event_time, r.zoned_time"),
                Row.of(LocalDate.parse("1969-12-31"), LocalDateTime.parse("1969-12-31T23:59:59.123"),
                        Instant.ofEpochMilli(-877)));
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

    @ParameterizedTest(name = "{0}, batch size {1}")
    @CsvSource({"SINGLE, 1", "SINGLE, 10", "CLUSTER, 1", "CLUSTER, 10"})
    void appliesChangelogInOrderAcrossBatchSizes(Mode mode, int batchSize) throws Exception {
        var stream = StreamExecutionEnvironment.getExecutionEnvironment();
        stream.setParallelism(1);
        var env = StreamTableEnvironment.create(stream);
        String table = createRedisTable(env, mode, "id BIGINT, name STRING, score BIGINT", "id",
                "'data-structure' = 'json', 'batch-size' = '" + batchSize + "', 'flush-interval' = '60'",
                "1", "2", "3", "4");
        var changelog = stream.fromElements(
                Row.ofKind(RowKind.INSERT, 1L, "original", 10L),
                Row.ofKind(RowKind.INSERT, 2L, "original", 20L),
                Row.ofKind(RowKind.INSERT, 3L, "untouched", 30L),
                Row.ofKind(RowKind.INSERT, 4L, "deleted", 40L),
                Row.ofKind(RowKind.UPDATE_BEFORE, 1L, "original", 10L),
                Row.ofKind(RowKind.UPDATE_AFTER, 1L, "updated", 11L),
                Row.ofKind(RowKind.DELETE, 2L, "original", 20L),
                Row.ofKind(RowKind.DELETE, 4L, "deleted", 40L),
                Row.ofKind(RowKind.INSERT, 2L, "reinserted", 21L));
        env.fromChangelogStream(changelog).executeInsert(table).await();
        probe(env, "BIGINT", "(1), (2), (3), (4)");

        assertRows(lookup(env, table, "JOIN", "id", "r.id, r.name, r.score"),
                Row.of(1L, "updated", 11L), Row.of(2L, "reinserted", 21L), Row.of(3L, "untouched", 30L));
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

    @ParameterizedTest
    @CsvSource({"SINGLE, json", "CLUSTER, json", "SINGLE, protobuf", "CLUSTER, protobuf"})
    void exchangesRedisRowsBetweenSqlRecAndFlink(Mode mode, String format) throws Exception {
        var stream = StreamExecutionEnvironment.getExecutionEnvironment();
        stream.setParallelism(1);
        var env = StreamTableEnvironment.create(stream);
        boolean protobuf = format.equals("protobuf");
        String key = "int64_value";
        String messageClass = RedisAllTypes.class.getName();
        String options = "'data-structure' = 'json', 'format' = '" + format + "'";
        if (protobuf) {
            options += ", 'protobuf.message-class-name' = '" + messageClass + "'";
        }
        long sqlRecId = 9007199254740993L;
        long flinkId = 9007199254740995L;
        String table = createRedisTable(env, mode,
                key + " BIGINT, optional_string STRING, repeated_int32 ARRAY<INT>", key, options,
                Long.toString(sqlRecId), "2", "3", Long.toString(flinkId), "5", "6");
        var config = new RedisConfig();
        config.url = redisUrl(mode);
        config.redisMode = mode.name().toLowerCase(Locale.ROOT);
        config.database = env.getCurrentDatabase();
        config.tableName = table;
        config.dataStructure = "json";
        config.format = format;
        config.protobufMessageClassName = protobuf ? messageClass : null;
        config.ttl = 1200;
        config.maxCacheSize = 0;
        config.cacheTtl = 0;
        config.primaryKey = key;
        config.primaryKeyIndex = 0;
        config.fieldSchemas = List.of(new FieldSchema(key, "BIGINT"), new FieldSchema("optional_string", "VARCHAR"),
                new FieldSchema("repeated_int32", "ARRAY<INTEGER>"));
        var redis = new RedisCalciteTable(config);
        var schema = CalciteSchema.createRootSchema(false);
        var database = schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema());
        database.add("items", redis);

        Row[] sqlRecRows = {
                Row.of(sqlRecId, "电影", protobuf ? new Integer[]{7, -1} : new Integer[]{7, null}),
                Row.of(2L, "", new Integer[0]),
                Row.of(3L, null, protobuf ? new Integer[0] : null)
        };
        database.add("typed_input", new CacheTable("typed_input",
                Linq4j.asEnumerable(Arrays.stream(sqlRecRows).map(RedisFlinkSqlTest::toSqlRecRow).collect(Collectors.toList())),
                redis.getRowType(new JavaTypeFactoryImpl()).getFieldList()));
        var inserted = executeSqlRec(schema, "INSERT INTO items SELECT * FROM typed_input");
        assertEquals(1, inserted.size());
        assertEquals(3L, inserted.get(0)[0]);
        probe(env, "BIGINT", "(" + sqlRecId + "), (2), (3)");
        assertRows(lookup(env, table, "JOIN", key, "r." + key + ", r.optional_string, r.repeated_int32"), sqlRecRows);

        var flinkRows = List.of(
                Row.of(flinkId, "é", protobuf ? new Integer[]{-2, 8} : new Integer[]{null, 8}),
                Row.of(5L, "", new Integer[0]),
                Row.of(6L, null, protobuf ? new Integer[0] : null));
        var source = stream.fromCollection(flinkRows,
                Types.ROW_NAMED(new String[]{key, "optional_string", "repeated_int32"},
                        Types.LONG, Types.STRING, Types.OBJECT_ARRAY(Types.INT)));
        env.createTemporaryView("typed_input", env.fromDataStream(source));
        env.executeSql("INSERT INTO " + table + " SELECT * FROM typed_input").await();
        for (Row expected : flinkRows) {
            var actual = executeSqlRec(schema, "SELECT * FROM items WHERE " + key + " = " + expected.getField(0));
            assertEquals(1, actual.size());
            assertArrayEquals(toSqlRecRow(expected), actual.get(0));
        }
    }

    private static Object[] toSqlRecRow(Row row) {
        Integer[] elements = (Integer[]) row.getField(2);
        return new Object[]{row.getField(0), row.getField(1), elements == null ? null : Arrays.asList(elements)};
    }

    private static List<Object[]> executeSqlRec(CalciteSchema schema, String sql) throws Exception {
        return NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME)
                .bind(schema, new ExecuteContextImpl(schema)).toList();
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
        String url = redisUrl(mode);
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

    private static String redisUrl(Mode mode) {
        return "redis://" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":" + mode.port + "/0";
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
