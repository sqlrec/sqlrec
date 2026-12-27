package com.sqlrec.connectors.redis;

import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecKvTable;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.common.internal.utils.DataCheckUtils;
import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.compiler.CompileManager;
import com.sqlrec.compiler.NormalSqlCompiler;
import com.sqlrec.connectors.ConnectorSqlMatrix;
import com.sqlrec.connectors.ConnectorSqlMatrix.KeyType;
import com.sqlrec.connectors.JsonColumnTypes;
import com.sqlrec.connectors.redis.calcite.RedisCalciteTable;
import com.sqlrec.connectors.redis.client.BaseRedisWrapper;
import com.sqlrec.connectors.redis.client.RedisClusterWrapper;
import com.sqlrec.connectors.redis.client.RedisWrapper;
import com.sqlrec.connectors.redis.config.RedisConfig;
import com.sqlrec.connectors.redis.config.RedisOptions;
import com.sqlrec.runtime.ExecuteContextImpl;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.schema.JavaFunctionUtils;
import com.sqlrec.udf.UdfManager;
import com.sqlrec.utils.SqlTestCase;
import io.lettuce.core.cluster.SlotHash;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.sql.type.SqlTypeName;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("integration")
class RedisSqlTest {
    private final String namespace = "sqlrec_redis_test_" + UUID.randomUUID();
    private final List<RedisKey> keysToDelete = new ArrayList<>();

    @Test
    @SilenceLoggers(SqlRecKvTable.class)
    void rejectsUnboundedScans() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of("t1", rowTable(Mode.SINGLE, "t1", "json")));
        new SqlTestCase("select * from t1")
                .setExpectedRootCause(new UnsupportedOperationException("Redis scan requires a primary key equality predicate"))
                .test(schema);
    }

    @Test
    void insertsUpdatesAndMovesJsonRowsByPrimaryKey() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of("t1", rowTable(Mode.SINGLE, "t1", "json", 1, 99)));
        new SqlTestCase("delete from t1 where id = 1", null).test(schema);
        new SqlTestCase("insert into t1 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("select * from t1 where id = 1",
                Collections.singletonList(new Object[]{1, "Alice1", 1})).test(schema);
        new SqlTestCase("update t1 set name = 'a' where id = 1", null).test(schema);
        new SqlTestCase("select * from t1 where id = 1 and name = 'a'",
                Collections.singletonList(new Object[]{1, "a", 1})).test(schema);
        new SqlTestCase("update t1 set name = 'Alice1' where id = 1", null).test(schema);
        new SqlTestCase("select * from t1 where id = 1 and name = 'Alice1'",
                Collections.singletonList(new Object[]{1, "Alice1", 1})).test(schema);
        new SqlTestCase("delete from t1 where id = 99", null).test(schema);
        new SqlTestCase("update t1 set id = 99, name = 'Moved' where id = 1",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t1 where id = 1",
                Collections.emptyList()).test(schema);
        new SqlTestCase("select * from t1 where id = 99",
                Collections.singletonList(new Object[]{99, "Moved", 1})).test(schema);
        new SqlTestCase("delete from t1 where id = 99", null).test(schema);
    }

    // Flink stores STRING as VARCHAR(2147483647) in Hive.
    @ParameterizedTest
    @ValueSource(strings = {"STRING NOT NULL", "VARCHAR NOT NULL", "VARCHAR(32) NOT NULL",
            "VARCHAR(2147483647) NOT NULL"})
    void globalHotRecallReadsRedisListByStringPrimaryKey(String keyType) throws Exception {
        var config = config(Mode.SINGLE, "global_hot_item", RedisOptions.LIST_DATA_STRUCTURE, List.of(
                new FieldSchema("invert_key", keyType),
                new FieldSchema("movie_id", "BIGINT"),
                new FieldSchema("score", "FLOAT")));
        config.cacheTtl = 0;
        var schema = sqlSchema(Map.of("global_hot_item", openTable(config)));
        keysToDelete.add(new RedisKey(config, "global"));
        keysToDelete.add(new RedisKey(config, "other"));

        execute(schema, "INSERT INTO global_hot_item VALUES ('global', 1, 0.8)");
        execute(schema, "INSERT INTO global_hot_item VALUES ('global', 2, 0.9), ('other', 3, 1.0)");

        checkRows(schema, """
                SELECT movie_id, 'global_hot_recall' AS rec_reason
                FROM global_hot_item WHERE invert_key = 'global' LIMIT 300
                """, List.of(new Object[]{2L, "global_hot_recall"}, new Object[]{1L, "global_hot_recall"}));
    }

    @Test
    void modifiesOnlyMatchingListRowsAndPreservesDuplicateValues() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of("t2", rowTable(Mode.SINGLE, "t2", "list", 1, 2, 3)));
        new SqlTestCase("delete from t2 where id = 1", null).test(schema);
        new SqlTestCase("delete from t2 where id = 2", null).test(schema);
        new SqlTestCase("delete from t2 where id = 3", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice2', 2)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 3)", null).test(schema);
        new SqlTestCase("select * from t2 where id = 1",
                Arrays.asList(
                        new Object[]{1, "Alice3", 3},
                        new Object[]{1, "Alice2", 2},
                        new Object[]{1, "Alice1", 1})).test(schema);
        new SqlTestCase("select * from t2 where id = 1 and name = 'Alice1'",
                Collections.singletonList(new Object[]{1, "Alice1", 1})).test(schema);
        new SqlTestCase("delete from t2 where id = 1 and name = 'Alice1'", null).test(schema);
        new SqlTestCase("select * from t2 where id = 1",
                Arrays.asList(
                        new Object[]{1, "Alice3", 3},
                        new Object[]{1, "Alice2", 2})).test(schema);

        // UPDATE replaces only the matching list entry under the shared index key.
        new SqlTestCase("update t2 set name = 'Alice3' where id = 1 and name = 'Alice2'",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t2 where id = 1 order by cnt",
                Arrays.asList(new Object[]{1, "Alice3", 2}, new Object[]{1, "Alice3", 3})).test(schema);

        // One new row equals another selected old row; both must still be updated.
        new SqlTestCase("update t2 set cnt = cnt + 1 where id = 1",
                Collections.singletonList(new Object[]{2L})).test(schema);
        new SqlTestCase("select * from t2 where id = 1 order by cnt",
                Arrays.asList(new Object[]{1, "Alice3", 3}, new Object[]{1, "Alice3", 4})).test(schema);

        new SqlTestCase("delete from t2 where id = 2", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (2, 'Existing', 5)", null).test(schema);
        new SqlTestCase("select * from t2 where id = 2",
                Collections.singletonList(new Object[]{2, "Existing", 5})).test(schema);
        new SqlTestCase("update t2 set id = 2 where id = 1 and cnt = 4",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t2 where id = 1",
                Collections.singletonList(new Object[]{1, "Alice3", 3})).test(schema);
        new SqlTestCase("select * from t2 where id = 2 order by cnt",
                Arrays.asList(new Object[]{2, "Alice3", 4}, new Object[]{2, "Existing", 5})).test(schema);

        // Identical list values are separate rows, so UPDATE must replace both.
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 3)", null).test(schema);
        new SqlTestCase("update t2 set name = 'Updated' where id = 1",
                Collections.singletonList(new Object[]{2L})).test(schema);
        new SqlTestCase("select * from t2 where id = 1",
                Arrays.asList(new Object[]{1, "Updated", 3}, new Object[]{1, "Updated", 3})).test(schema);
        new SqlTestCase("update t2 set id = 2 where id = 99",
                Collections.singletonList(new Object[]{0L})).test(schema);

        new SqlTestCase("delete from t2 where id = 1", null).test(schema);
        new SqlTestCase("delete from t2 where id = 2", null).test(schema);
    }

    @Test
    void joinsListRowsAndPreservesUnmatchedLeftRows() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of("t2", rowTable(Mode.SINGLE, "t2", "list", 1, 2),
                "t3", new InputTable()));
        new SqlTestCase("insert into t2 values (1, 'Alice2', 2)", List.<Object[]>of(new Object[]{1L})).test(schema);
        new SqlTestCase("insert into t2 values (1, 'Alice3', 3)", List.<Object[]>of(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from t3 left join t2 on t3.id = t2.id order by t3.id, t2.name",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice2", 2},
                        new Object[]{1, "Alice", 1, "Alice3", 3},
                        new Object[]{2, "Bob", null, null, null},
                        new Object[]{3, "Charlie", null, null, null})).test(schema);
        new SqlTestCase("select * from t3 left join t2 on t3.id = t2.id where t3.name = 'Alice'",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice3", 3},
                        new Object[]{1, "Alice", 1, "Alice2", 2})).test(schema);
        new SqlTestCase("select * from t3 join t2 on t3.id = t2.id",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice3", 3},
                        new Object[]{1, "Alice", 1, "Alice2", 2})).test(schema);
        new SqlTestCase("select * from t3 join t2 on t3.id = t2.id where t3.name = 'Alice'",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice3", 3},
                        new Object[]{1, "Alice", 1, "Alice2", 2})).test(schema);
        new SqlTestCase("select * from t3 join t2 on t3.id = t2.id where t2.name = 'Alice1'",
                Collections.emptyList()).test(schema);
        new SqlTestCase("select * from t3 join t2 on t3.id = t2.id where t2.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, "Alice", 1, "Alice2", 2})).test(schema);
        new SqlTestCase("select t3.* from t3 join t2 on t3.id = t2.id where t2.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, "Alice"})).test(schema);
        new SqlTestCase("select t3.*, t2.* from t3 join t2 on t3.id = t2.id where t2.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, "Alice", 1, "Alice2", 2})).test(schema);
        new SqlTestCase("select t3.id id1, t2.id id2 from t3 join t2 on t3.id = t2.id where t2.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, 1})).test(schema);
    }

    @Test
    void aggregatesLookupResultsAndPreservesDuplicatesAcrossUnionAll() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of("t2", rowTable(Mode.SINGLE, "t2", "list", 1, 2),
                "t3", new InputTable()));
        new SqlTestCase("insert into t2 values (1, 'Alice2', 2)", List.<Object[]>of(new Object[]{1L})).test(schema);
        new SqlTestCase("insert into t2 values (1, 'Alice3', 3)", List.<Object[]>of(new Object[]{1L})).test(schema);
        new SqlTestCase("select id1, count(id2) from ( " +
                "select t3.id id1, t2.id id2 from t3 join t2 on t3.id = t2.id where t2.name = 'Alice2'" +
                ") group by id1 order by id1 limit 10",
                Collections.singletonList(new Object[]{1, 1L})).test(schema);
        new SqlTestCase("select * from ( " +
                "select t3.id id1, t2.id id2 from t3 join t2 on t3.id = t2.id where t2.name = 'Alice2'" +
                ") t " +
                "union all " +
                "select * from ( " +
                "select t3.id id1, t2.id id2 from t3 join t2 on t3.id = t2.id where t2.name = 'Alice3'" +
                ") t2 ",
                Arrays.asList(new Object[]{1, 1}, new Object[]{1, 1})).test(schema);
    }

    @Test
    void movesClusterJsonKeysAcrossSlotsAndRejectsOccupiedDestinations() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of("ct1", rowTable(Mode.CLUSTER, "ct1", "json", 1, 9)));
        new SqlTestCase("delete from ct1 where id = 1", null).test(schema);
        new SqlTestCase("insert into ct1 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("select * from ct1 where id = 1",
                Collections.singletonList(new Object[]{1, "Alice1", 1})).test(schema);
        new SqlTestCase("update ct1 set name = 'a' where id = 1", null).test(schema);
        new SqlTestCase("select * from ct1 where id = 1 and name = 'a'",
                Collections.singletonList(new Object[]{1, "a", 1})).test(schema);
        new SqlTestCase("update ct1 set name = 'Alice1' where id = 1", null).test(schema);
        new SqlTestCase("select * from ct1 where id = 1 and name = 'Alice1'",
                Collections.singletonList(new Object[]{1, "Alice1", 1})).test(schema);
        new SqlTestCase("delete from ct1 where id = 9", null).test(schema);
        assertNotEquals(SlotHash.getSlot(namespace + ":ct1:1"), SlotHash.getSlot(namespace + ":ct1:9"));
        new SqlTestCase("update ct1 set id = 9, name = 'Moved' where id = 1",
                Collections.singletonList(new Object[]{1L})).test(schema);
        new SqlTestCase("select * from ct1 where id = 1",
                Collections.emptyList()).test(schema);
        new SqlTestCase("select * from ct1 where id = 9",
                Collections.singletonList(new Object[]{9, "Moved", 1})).test(schema);
        try {
            new SqlTestCase("insert into ct1 (ID, NAME, CNT) values (1, 'Occupied', 10)", null).test(schema);
            new SqlTestCase("update ct1 set id = 1, name = 'Conflict' where id = 9", null,
                    new RuntimeException("destination key already exists")).test(schema);
            new SqlTestCase("select * from ct1 where id = 1",
                    Collections.singletonList(new Object[]{1, "Occupied", 10})).test(schema);
            new SqlTestCase("select * from ct1 where id = 9",
                    Collections.singletonList(new Object[]{9, "Moved", 1})).test(schema);
        } finally {
            new SqlTestCase("delete from ct1 where id = 1", null).test(schema);
            new SqlTestCase("delete from ct1 where id = 9", null).test(schema);
        }
    }

    @Test
    void joinsClusterLookupTablesAndRetainsUnmatchedRows() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of("ct1", rowTable(Mode.CLUSTER, "ct1", "json"),
                "ct2", rowTable(Mode.CLUSTER, "ct2", "list", 1), "ct3", new InputTable()));
        // List mode tests
        new SqlTestCase("delete from ct2 where id = 1", null).test(schema);
        new SqlTestCase("insert into ct2 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("insert into ct2 (ID, NAME, CNT) values (1, 'Alice2', 2)", null).test(schema);
        new SqlTestCase("insert into ct2 (ID, NAME, CNT) values (1, 'Alice3', 3)", null).test(schema);
        new SqlTestCase("select * from ct2 where id = 1",
                Arrays.asList(
                        new Object[]{1, "Alice3", 3},
                        new Object[]{1, "Alice2", 2},
                        new Object[]{1, "Alice1", 1})).test(schema);
        new SqlTestCase("select * from ct2 where id = 1 and name = 'Alice1'",
                Collections.singletonList(new Object[]{1, "Alice1", 1})).test(schema);
        new SqlTestCase("delete from ct2 where id = 1 and name = 'Alice1'", null).test(schema);
        new SqlTestCase("select * from ct2 where id = 1",
                Arrays.asList(
                        new Object[]{1, "Alice3", 3},
                        new Object[]{1, "Alice2", 2})).test(schema);

        // Join tests: cluster Redis table joined with in-memory table
        new SqlTestCase("select * from ct3 left join ct1 on ct3.id = ct1.id",
                Arrays.asList(
                        new Object[]{1, "Alice", null, null, null},
                        new Object[]{2, "Bob", null, null, null},
                        new Object[]{3, "Charlie", null, null, null})).test(schema);
        new SqlTestCase("select * from ct3 left join ct1 on ct3.id = ct1.id where ct3.name = 'Alice'",
                Collections.singletonList(new Object[]{1, "Alice", null, null, null})).test(schema);
        new SqlTestCase("select * from ct3 join ct1 on ct3.id = ct1.id",
                Collections.emptyList()).test(schema);
        new SqlTestCase("select * from ct3 join ct2 on ct3.id = ct2.id",
                Arrays.asList(
                        new Object[]{1, "Alice", 1, "Alice3", 3},
                        new Object[]{1, "Alice", 1, "Alice2", 2})).test(schema);
        new SqlTestCase("select * from ct3 join ct2 on ct3.id = ct2.id where ct2.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, "Alice", 1, "Alice2", 2})).test(schema);
        new SqlTestCase("select ct3.id id1, ct2.id id2 from ct3 join ct2 on ct3.id = ct2.id where ct2.name = 'Alice2'",
                Collections.singletonList(new Object[]{1, 1})).test(schema);
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void listRetainsTheMostRecentRowsUpToItsConfiguredLimit(Mode mode) throws Exception {
        CalciteSchema schema = sqlSchema(Map.of("t2", rowTable(mode, "t2", "list", 1)));
        new SqlTestCase("delete from t2 where id = 1", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice2', 2)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 3)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 4)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 5)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 6)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 7)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 8)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 9)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 10)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 11)", null).test(schema);
        new SqlTestCase("select * from t2 where id = 1",
                Arrays.asList(
                        new Object[]{1, "Alice3", 11},
                        new Object[]{1, "Alice3", 10},
                        new Object[]{1, "Alice3", 9},
                        new Object[]{1, "Alice3", 8},
                        new Object[]{1, "Alice3", 7},
                        new Object[]{1, "Alice3", 6},
                        new Object[]{1, "Alice3", 5},
                        new Object[]{1, "Alice3", 4},
                        new Object[]{1, "Alice3", 3},
                        new Object[]{1, "Alice2", 2})).test(schema);
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void adaptsScalarArrayAndMapColumns(Mode mode) throws Exception {
        List<Object[]> expected = JsonColumnTypes.rows();
        for (String structure : List.of("json", "list")) {
            var config = config(mode, structure + "_types", structure, JsonColumnTypes.FIELDS);
            CalciteSchema schema = sqlSchema(Map.of("items", openTable(config, JsonColumnTypes.LARGE_KEY, 2)));
            schema.add("typed_input", JsonColumnTypes.inputTable());

            new SqlTestCase("insert into items select * from typed_input",
                    List.<Object[]>of(new Object[]{2L})).test(schema);
            new SqlTestCase("select * from items where id = " + JsonColumnTypes.LARGE_KEY, expected.subList(0, 1))
                    .test(schema);
            new SqlTestCase("select * from items where id = 2", expected.subList(1, 2)).test(schema);
        }
    }

    @Test
    void protobufRoundTripsTypedValuesAndMovesTheKey() throws Exception {
        long id = 9_007_199_254_740_993L;
        CalciteSchema schema = sqlSchema(Map.of("redis_proto", protobufTable(id, -id)));
        UdfManager.addFunction(
                schema.getSubSchema(Consts.DEFAULT_SCHEMA_NAME, false),
                "array_contains_all",
                "com.sqlrec.udf.scalar.ArrayContainsAllFunction"
        );

        String columns = "(int64_value, string_value, double_value, bool_value, status, "
                + "repeated_int32, repeated_string)";

        new SqlTestCase("delete from redis_proto where int64_value = " + id, null)
                .test(schema);
        new SqlTestCase(
                "insert into redis_proto " + columns + " values ("
                        + id + ", 'Alice', 95.5, true, 'ACTIVE', "
                        + "ARRAY[1, 2, 3], ARRAY['red', 'blue'])",
                null).test(schema);
        new SqlTestCase(
                "select * from redis_proto where int64_value = " + id,
                Collections.singletonList(new Object[]{
                        id, "Alice", 95.5D, true, "ACTIVE",
                        Arrays.asList(1, 2, 3), Arrays.asList("red", "blue")}))
                .test(schema);

        new SqlTestCase(
                "update redis_proto set string_value = 'Alice-updated', "
                        + "double_value = 99.25, bool_value = false, "
                        + "status = 'DISABLED', repeated_int32 = ARRAY[4, 5], "
                        + "repeated_string = ARRAY['green', 'yellow'] "
                        + "where int64_value = " + id,
                null).test(schema);
        new SqlTestCase(
                "select * from redis_proto where int64_value = " + id
                        + " and status = 'DISABLED' "
                        + "and array_contains_all(repeated_int32, ARRAY[4, 5])",
                Collections.singletonList(
                        new Object[]{
                                id, "Alice-updated", 99.25D, false, "DISABLED",
                                Arrays.asList(4, 5), Arrays.asList("green", "yellow")}))
                .test(schema);

        long newId = -id;
        new SqlTestCase("delete from redis_proto where int64_value = " + newId, null).test(schema);
        try {
            new SqlTestCase("update redis_proto set int64_value = " + newId + " where int64_value = " + id,
                    Collections.singletonList(new Object[]{1L})).test(schema);
            new SqlTestCase("select * from redis_proto where int64_value = " + id,
                    Collections.emptyList()).test(schema);
            new SqlTestCase("select * from redis_proto where int64_value = " + newId,
                    Collections.singletonList(new Object[]{newId, "Alice-updated", 99.25D, false, "DISABLED",
                            Arrays.asList(4, 5), Arrays.asList("green", "yellow")})).test(schema);
        } finally {
            new SqlTestCase("delete from redis_proto where int64_value = " + id, null).test(schema);
            new SqlTestCase("delete from redis_proto where int64_value = " + newId, null).test(schema);
        }
    }

    @ParameterizedTest(name = "{0}, storage={1}, encoding={2}")
    @MethodSource("rowLifecycleCases")
    void preservesTypedRowsThroughRedisLifecycle(RedisTarget target, String structure, String format) throws Exception {
        boolean list = RedisOptions.LIST_DATA_STRUCTURE.equals(structure);
        boolean protobuf = RedisOptions.PROTOBUF_FORMAT.equals(format);
        var fields = List.of(new FieldSchema("int64_value", "BIGINT"), new FieldSchema("string_value", "VARCHAR"),
                new FieldSchema("optional_string", "VARCHAR"), new FieldSchema("repeated_int32", "ARRAY<INTEGER>"),
                protobuf ? new FieldSchema("status", "VARCHAR")
                        : new FieldSchema("counts", "MAP<VARCHAR, ARRAY<BIGINT>>"));
        var config = config(target, structure, fields);
        config.format = format;
        if (protobuf) {
            config.protobufMessageClassName = "com.sqlrec.connectors.redis.proto.RedisAllTypes";
        }

        long source = JsonColumnTypes.LARGE_KEY;
        long destination = 2L;
        long untouched = 3L;
        var table = openTable(config, source, destination, untouched);
        var schema = sqlSchema(Map.of("items", table));
        Object payload = protobuf ? "ACTIVE" : Map.of("电影", List.of(source, -7L));
        Object emptyPayload = protobuf ? "DISABLED" : Map.of();
        Object[] original = {source, "main", null, protobuf ? List.of(1, 2) : Arrays.asList(1, null), payload};
        Object[] guard = {untouched, "guard", "", List.of(), emptyPayload};
        Object[] peer = {source, "peer", null, protobuf ? List.of() : null, emptyPayload};
        Object[] existing = {destination, "existing", "保留", List.of(5), emptyPayload};
        List<Object[]> input = list ? List.of(original, guard, peer, peer, existing) : List.of(original, guard);
        schema.add("typed_input", new CacheTable("typed_input", Linq4j.asEnumerable(input),
                table.getRowType(new JavaTypeFactoryImpl()).getFieldList()));

        ConnectorSqlMatrix.check(schema, "INSERT INTO items SELECT * FROM typed_input", (long) input.size());
        assertRowsAtKey(schema, source, list ? List.of(original, peer, peer) : List.<Object[]>of(original));
        assertRowsAtKey(schema, destination, list ? List.<Object[]>of(existing) : List.of());

        String mainRow = " WHERE int64_value = " + source + " AND string_value = 'main'";
        String arraySql = protobuf ? "ARRAY[7, 8]" : "ARRAY[7, CAST(NULL AS INTEGER)]";
        ConnectorSqlMatrix.check(schema, "UPDATE items SET optional_string = '', repeated_int32 = " + arraySql + mainRow,
                1L);
        Object[] updated = {source, "main", "", protobuf ? List.of(7, 8) : Arrays.asList(7, null), payload};
        assertRowsAtKey(schema, source, list ? List.of(updated, peer, peer) : List.<Object[]>of(updated));

        ConnectorSqlMatrix.check(schema, "UPDATE items SET int64_value = " + destination + mainRow, 1L);
        Object[] moved = updated.clone();
        moved[0] = destination;
        assertRowsAtKey(schema, source, list ? List.of(peer, peer) : List.of());
        assertRowsAtKey(schema, destination, list ? List.of(existing, moved) : List.<Object[]>of(moved));

        ConnectorSqlMatrix.check(schema,
                "DELETE FROM items WHERE int64_value = " + destination + " AND string_value = 'main'", 1L);
        assertRowsAtKey(schema, destination, list ? List.<Object[]>of(existing) : List.of());
        if (list) {
            ConnectorSqlMatrix.check(schema,
                    "DELETE FROM items WHERE int64_value = " + source + " AND string_value = 'peer'", 2L);
            assertRowsAtKey(schema, source, List.of());
        }
        assertRowsAtKey(schema, untouched, List.<Object[]>of(guard));
    }

    @ParameterizedTest(name = "{0}, storage=string, value={1}")
    @MethodSource("stringLifecycleCases")
    void stringStorageRoundTripsScalarTypesAndSupportsKeyUpdates(RedisTarget target, ScalarValue value)
            throws Exception {
        var config = config(target, RedisOptions.STRING_DATA_STRUCTURE,
                List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("payload", value.name())));
        var table = openTable(config, 1, 2);
        var schema = sqlSchema(Map.of("items", table));
        var input = List.<Object[]>of(new Object[]{1, value.initial});
        schema.add("typed_input", new CacheTable("typed_input", Linq4j.asEnumerable(input),
                table.getRowType(new JavaTypeFactoryImpl()).getFieldList()));
        ConnectorSqlMatrix.check(schema, "INSERT INTO items SELECT * FROM typed_input", 1L);
        checkRows(schema, "SELECT * FROM items WHERE id = 1", input);
        ConnectorSqlMatrix.check(schema, "UPDATE items SET payload = " + value.updatedSql + " WHERE id = 1", 1L);
        checkRows(schema, "SELECT * FROM items WHERE id = 1", List.<Object[]>of(new Object[]{1, value.updated}));
        ConnectorSqlMatrix.check(schema, "UPDATE items SET id = 2 WHERE id = 1", 1L);
        checkRows(schema, "SELECT * FROM items WHERE id = 1", List.of());
        checkRows(schema, "SELECT * FROM items WHERE id = 2", List.<Object[]>of(new Object[]{2, value.updated}));
        ConnectorSqlMatrix.check(schema, "DELETE FROM items WHERE id = 2", 1L);
        checkRows(schema, "SELECT * FROM items WHERE id = 2", List.of());
    }

    private static void assertRowsAtKey(CalciteSchema schema, long key, List<Object[]> rows) throws Exception {
        checkRows(schema, "SELECT * FROM items WHERE int64_value = " + key + " ORDER BY string_value", rows);
    }

    private static void checkRows(CalciteSchema schema, String sql, List<Object[]> rows) throws Exception {
        new SqlTestCase(sql, rows).setDebugOutput(false).test(schema);
    }

    private static Stream<Arguments> rowLifecycleCases() {
        return redisTargets().flatMap(target -> Stream.of(RedisOptions.JSON_DATA_STRUCTURE, RedisOptions.LIST_DATA_STRUCTURE)
                .flatMap(structure -> Stream.of(RedisOptions.JSON_FORMAT, RedisOptions.PROTOBUF_FORMAT)
                        .map(format -> Arguments.of(target, structure, format))));
    }

    private static Stream<Arguments> stringLifecycleCases() {
        return redisTargets().flatMap(target -> Arrays.stream(ScalarValue.values())
                .map(value -> Arguments.of(target, value)));
    }

    private static Stream<RedisTarget> redisTargets() {
        var targets = new ArrayList<>(List.of(
                new RedisTarget("default standalone", Mode.SINGLE, Mode.SINGLE.url()),
                new RedisTarget("default cluster", Mode.CLUSTER, Mode.CLUSTER.url())));
        // Optional upstream Redis instances supplement the project's default Valkey deployment.
        String singleUrl = System.getenv("SQLREC_TEST_REDIS_SINGLE_URL");
        if (singleUrl != null && !singleUrl.isBlank()) {
            targets.add(new RedisTarget("Redis standalone", Mode.SINGLE, singleUrl));
        }
        String clusterUrl = System.getenv("SQLREC_TEST_REDIS_CLUSTER_URL");
        if (clusterUrl != null && !clusterUrl.isBlank()) {
            targets.add(new RedisTarget("Redis cluster", Mode.CLUSTER, clusterUrl));
        }
        return targets.stream();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("redisTargets")
    void jsonRoundTripsDateKeysAndTemporalValues(RedisTarget target) throws Exception {
        var config = config(target, RedisOptions.JSON_DATA_STRUCTURE, List.of(
                new FieldSchema("day_value", "DATE"), new FieldSchema("clock_value", "TIME(3)"),
                new FieldSchema("event_time", "TIMESTAMP(3)"), new FieldSchema("events", "ARRAY<TIMESTAMP(3)>")));
        config.maxCacheSize = 0;
        config.cacheTtl = 0;
        var schema = sqlSchema(Map.of("items", openTable(config, -1)));
        checkRows(schema, """
                INSERT INTO items VALUES
                    (DATE '1969-12-31', TIME '12:34:56.123', TIMESTAMP '1969-12-31 23:59:59.123',
                     ARRAY[TIMESTAMP '1969-12-31 23:59:59.123', CAST(NULL AS TIMESTAMP(3))])
                """, List.<Object[]>of(new Object[]{1L}));
        checkRows(schema, """
                SELECT EXTRACT(YEAR FROM day_value), clock_value, event_time, events
                FROM items WHERE day_value = DATE '1969-12-31'
                """, List.<Object[]>of(new Object[]{1969L, 45_296_123, -877L, Arrays.asList(-877L, null)}));
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void stringStorageRejectsMoreThanTwoFields(Mode mode) {
        var config = config(mode, "invalid", "string", List.of(
                new FieldSchema("ID", "INTEGER"), new FieldSchema("SCORE", "INTEGER"),
                new FieldSchema("EXTRA", "INTEGER")));
        var failure = assertThrows(IllegalArgumentException.class, () -> new RedisCalciteTable(config));
        assertTrue(failure.getMessage().contains("exactly 2 fields"));
    }

    @Test
    void joinsCachedRedisKeysAndAppliesLimit() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of(
                "t1", rowTable(Mode.SINGLE, "t1", "json", 1),
                "t2", rowTable(Mode.SINGLE, "t2", "list", 1)));

        new SqlTestCase("delete from t1 where id = 1", null).test(schema);
        new SqlTestCase("insert into t1 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("delete from t2 where id = 1", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice2', 2)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 3)", null).test(schema);

        new SqlTestCase("cache table t3 as select id from t1 where id = 1", null).test(schema);

        new SqlTestCase("select * from t3 join t3 t on 1=1", Arrays.<Object[]>asList(new Object[]{1, 1}), """
                LogicalProject(id=[$0], id0=[$1])
                  LogicalJoin(condition=[true], joinType=[inner])
                    LogicalTableScan(table=[[t3]])
                    LogicalTableScan(table=[[t3]])""", """
                EnumerableNestedLoopJoin(condition=[true], joinType=[inner])
                  EnumerableTableScan(table=[[t3]])
                  EnumerableTableScan(table=[[t3]])""", null).test(schema);

        new SqlTestCase("select * from t3 join t3 t on t3.id = t.id", Arrays.<Object[]>asList(new Object[]{1, 1}), """
                LogicalProject(id=[$0], id0=[$1])
                  LogicalJoin(condition=[=($0, $1)], joinType=[inner])
                    LogicalTableScan(table=[[t3]])
                    LogicalTableScan(table=[[t3]])""", """
                EnumerableMergeJoin(condition=[=($0, $1)], joinType=[inner])
                  EnumerableSort(sort0=[$0], dir0=[ASC])
                    EnumerableTableScan(table=[[t3]])
                  EnumerableSort(sort0=[$0], dir0=[ASC])
                    EnumerableTableScan(table=[[t3]])""", null).test(schema);

        new SqlTestCase("select t3.id, t2.name from t3 join t2 on t3.id = t2.id limit 2", Arrays.<Object[]>asList(new Object[]{1, "Alice3"}, new Object[]{1, "Alice2"}), """
                LogicalSort(fetch=[2])
                  LogicalProject(id=[$0], name=[$2])
                    LogicalJoin(condition=[=($0, $1)], joinType=[inner])
                      LogicalTableScan(table=[[t3]])
                      LogicalTableScan(table=[[default, t2]])""", """
                EnumerableCalc(expr#0..3=[{inputs}], id=[$t0], name=[$t2])
                  EnumerableLimit(fetch=[2])
                    SqlrecEnumerableKvJoin(condition=[=($0, $1)], joinType=[inner])
                      EnumerableTableScan(table=[[t3]])
                      EnumerableTableScan(table=[[default, t2]])""", null).test(schema);
    }

    @Test
    void joinsRedisLookupInsideASqlFunction() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of(
                "t1", rowTable(Mode.SINGLE, "t1", "json"),
                "t2", rowTable(Mode.SINGLE, "t2", "list", 1)));

        CalciteSchemaFactory.setGlobalSchema(schema);
        JavaFunctionUtils.setSkipHmsQuery(true);
        try {
            List<String> joinFuncSqlList = Arrays.asList(
                    "create or replace sql function test_join",
                    "define input table user_info(id integer)",
                    "cache table t4 as select user_info.id, t2.name from user_info join t2 on user_info.id = t2.id",
                    "return t4"
            );
            new CompileManager().compileSqlFunction("test_join", joinFuncSqlList);

            new SqlTestCase("delete from t2 where id = 1", null).test(schema);
            new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
            new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice2', 2)", null).test(schema);
            new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 3)", null).test(schema);

            new SqlTestCase("cache table t3 as select 1 as id", null).test(schema);
            new SqlTestCase("call test_join(t3)", Arrays.<Object[]>asList(new Object[]{1, "Alice3"}, new Object[]{1, "Alice2"}, new Object[]{1, "Alice1"})).test(schema);
        } finally {
            JavaFunctionUtils.setSkipHmsQuery(false);
            CalciteSchemaFactory.setGlobalSchema(null);
        }

    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("redisTargets")
    void joinsWideSqlFunctionInputToRedisUsingDeclaredColumns(RedisTarget target) throws Exception {
        var config = config(target, RedisOptions.JSON_DATA_STRUCTURE, rowFields());
        config.maxCacheSize = 0;
        config.cacheTtl = 0;
        CalciteSchema schema = sqlSchema(Map.of("lookup_rows", openTable(config, 1)));

        execute(schema, "INSERT INTO lookup_rows VALUES (1, 'from_redis', 80)");
        execute(schema, """
                CACHE TABLE upstream AS
                SELECT 1 AS id, 42 AS payload, 888 AS weight
                UNION ALL SELECT 2, 43, 999
                """);

        CalciteSchemaFactory.setGlobalSchema(schema);
        JavaFunctionUtils.setSkipHmsQuery(true);
        try {
            new CompileManager().compileSqlFunction("wide_redis_lookup", List.of(
                    "CREATE SQL FUNCTION wide_redis_lookup",
                    "DEFINE INPUT TABLE input_rows(id INT, payload INT)",
                    """
                    RETURN SELECT q.id, q.payload, r.id AS redis_id, r.name, r.cnt
                    FROM input_rows q LEFT JOIN lookup_rows r ON q.id = r.id
                    ORDER BY q.id
                    """));
            var context = new ExecuteContextImpl(schema);
            context.setVariable("IGNORE_JOIN_QUERY_EXCEPTION", "false");
            new SqlTestCase("CALL wide_redis_lookup(upstream)", List.of(
                    new Object[]{1, 42, 1, "from_redis", 80},
                    new Object[]{2, 43, null, null, null})).test(schema, context);
        } finally {
            JavaFunctionUtils.setSkipHmsQuery(false);
            CalciteSchemaFactory.setGlobalSchema(null);
        }
    }

    @Test
    void joinsAllCachedKeysToRedisListRows() throws Exception {
        CalciteSchema schema = sqlSchema(Map.of(
                "t1", rowTable(Mode.SINGLE, "t1", "json"),
                "t2", rowTable(Mode.SINGLE, "t2", "list", 1, 2, 3)));

        new SqlTestCase("delete from t2 where id = 1", null).test(schema);
        new SqlTestCase("delete from t2 where id = 2", null).test(schema);
        new SqlTestCase("delete from t2 where id = 3", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice2', 2)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (1, 'Alice3', 3)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (2, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (2, 'Alice2', 2)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (2, 'Alice3', 3)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (3, 'Alice1', 1)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (3, 'Alice2', 2)", null).test(schema);
        new SqlTestCase("insert into t2 (ID, NAME, CNT) values (3, 'Alice3', 3)", null).test(schema);

        new SqlTestCase("cache table t3 as select cnt id from t2 where id = 1 order by id", null).test(schema);

        new SqlTestCase("select * from t3", Arrays.<Object[]>asList(new Object[]{1}, new Object[]{2}, new Object[]{3}), """
                LogicalProject(id=[$0])
                  LogicalTableScan(table=[[t3]])""", """
                EnumerableTableScan(table=[[t3]])""", null).test(schema);

        new SqlTestCase("select * from t3 join t2 on t3.id = t2.id", Arrays.<Object[]>asList(
                new Object[]{1, 1, "Alice3", 3},
                new Object[]{2, 2, "Alice3", 3},
                new Object[]{3, 3, "Alice3", 3},
                new Object[]{1, 1, "Alice2", 2},
                new Object[]{2, 2, "Alice2", 2},
                new Object[]{3, 3, "Alice2", 2},
                new Object[]{1, 1, "Alice1", 1},
                new Object[]{2, 2, "Alice1", 1},
                new Object[]{3, 3, "Alice1", 1}), """
                LogicalProject(id=[$0], ID0=[$1], NAME=[$2], CNT=[$3])
                  LogicalJoin(condition=[=($0, $1)], joinType=[inner])
                    LogicalTableScan(table=[[t3]])
                    LogicalTableScan(table=[[default, t2]])""", """
                SqlrecEnumerableKvJoin(condition=[=($0, $1)], joinType=[inner])
                  EnumerableTableScan(table=[[t3]])
                  EnumerableTableScan(table=[[default, t2]])""", null).test(schema);
    }

    @Test
    void consecutiveInnerJoinsUseKeysReturnedByPreviousKvTables() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        assertQuery(schema, """
                select q.id, u.name, i.name, d.name
                from requests q
                join users u on q.id = u.id
                join items i on u.cnt = i.id
                join details d on i.cnt = d.id
                order by q.id, i.name
                """, List.of(
                new Object[]{1, "Alice", "ItemA", "DetailA"},
                new Object[]{1, "Alice", "ItemB", "DetailB"}), 3);
    }

    @Test
    void consecutiveInnerAndLeftJoinsPreserveUnmatchedLastLookup() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        assertQuery(schema, """
                select q.id, u.name, i.name, d.name
                from requests q
                join users u on q.id = u.id
                join items i on u.cnt = i.id
                left join details d on i.cnt = d.id
                order by q.id, i.name
                """, List.of(
                new Object[]{1, "Alice", "ItemA", "DetailA"},
                new Object[]{1, "Alice", "ItemB", "DetailB"},
                new Object[]{2, "Bob", "ItemC", null}), 3);
    }

    @Test
    void consecutiveLeftJoinsPreserveMissingAndNullKeys() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        assertQuery(schema, """
                select q.id, u.name, i.name, d.name
                from requests q
                left join users u on q.id = u.id
                left join items i on u.cnt = i.id
                left join details d on i.cnt = d.id
                order by q.id nulls last, i.name
                """, List.of(
                new Object[]{1, "Alice", "ItemA", "DetailA"},
                new Object[]{1, "Alice", "ItemB", "DetailB"},
                new Object[]{2, "Bob", "ItemC", null},
                new Object[]{3, null, null, null},
                new Object[]{null, null, null, null}), 3);
    }

    @Test
    void sameKvTableCanBeJoinedThroughMultipleAliases() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        assertQuery(schema, """
                select q.id, u.name, other.name
                from requests q
                join users u on q.id = u.id
                join users other on u.id = other.id
                order by q.id
                """, List.of(
                new Object[]{1, "Alice", "Alice"},
                new Object[]{2, "Bob", "Bob"}), 2);
    }

    @Test
    void leftNestedJoinPreservesProjectionAndFilter() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        assertQuery(schema, """
                select x.request_id, x.user_name, i.name, d.name
                from (
                    select u.cnt as item_id, q.id as request_id, u.name as user_name
                    from requests q join users u on q.id = u.id
                    where q.id = 1
                ) x
                join items i on x.item_id = i.id
                join details d on i.cnt = d.id
                order by x.request_id, i.name
                """, List.of(
                new Object[]{1, "Alice", "ItemA", "DetailA"},
                new Object[]{1, "Alice", "ItemB", "DetailB"}), 3);
    }

    @Test
    void leftNestedLimitRunsBeforeOuterKvJoin() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        // ItemC has no detail. Limiting after the outer JOIN would incorrectly retain ItemA too.
        assertQuery(schema, """
                select x.request_id, x.item_name, d.name
                from (
                    select i.cnt as detail_id, q.id as request_id, i.name as item_name
                    from requests q
                    join users u on q.id = u.id
                    join items i on u.cnt = i.id
                    order by i.name desc
                    limit 2
                ) x
                join details d on x.detail_id = d.id
                order by x.request_id, x.item_name
                """, List.<Object[]>of(new Object[]{1, "ItemB", "DetailB"}), 3);
    }

    @Test
    void multipleLeftNestedQueriesCanFeedKvJoin() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        assertQuery(schema, """
                select x.request_id, x.item_name, d.name
                from (
                    select y.detail_id, y.request_id, y.item_name
                    from (
                        select q.id as request_id, i.name as item_name, i.cnt as detail_id
                        from requests q
                        join users u on q.id = u.id
                        join items i on u.cnt = i.id
                    ) y
                    where y.request_id = 1
                ) x
                left join details d on x.detail_id = d.id
                order by x.request_id, x.item_name
                """, List.of(
                new Object[]{1, "ItemA", "DetailA"},
                new Object[]{1, "ItemB", "DetailB"}), 3);
    }

    @Test
    void leftNestedFilterOnKvValueUsesPrimaryKeyLookups() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        new SqlTestCase("""
                select x.request_id, x.item_name, d.name
                from (
                    select y.detail_id, y.request_id, y.item_name
                    from (
                        select q.id as request_id, i.name as item_name, i.cnt as detail_id
                        from requests q
                        join users u on q.id = u.id
                        join items i on u.cnt = i.id
                    ) y
                    where y.detail_id >= 200
                ) x
                left join details d on x.detail_id = d.id
                order by x.request_id, x.item_name
                """, List.of(
                new Object[]{1, "ItemB", "DetailB"},
                new Object[]{2, "ItemC", null}), """
                LogicalSort(sort0=[$0], sort1=[$1], dir0=[ASC], dir1=[ASC])
                  LogicalProject(request_id=[$1], item_name=[$2], name=[$4])
                    LogicalJoin(condition=[=($0, $3)], joinType=[left])
                      LogicalProject(detail_id=[$2], request_id=[$0], item_name=[$1])
                        LogicalFilter(condition=[>=($2, 200)])
                          LogicalProject(request_id=[$0], item_name=[$5], detail_id=[$6])
                            LogicalJoin(condition=[=($3, $4)], joinType=[inner])
                              LogicalJoin(condition=[=($0, $1)], joinType=[inner])
                                LogicalTableScan(table=[[requests]])
                                LogicalTableScan(table=[[default, users]])
                              LogicalTableScan(table=[[default, items]])
                      LogicalTableScan(table=[[default, details]])
                """, """
                EnumerableCalc(expr#0..5=[{inputs}], request_id=[$t1], item_name=[$t2], name=[$t4])
                  SqlrecEnumerableKvJoin(condition=[=($0, $3)], joinType=[left])
                    EnumerableSort(sort0=[$1], sort1=[$2], dir0=[ASC], dir1=[ASC])
                      EnumerableCalc(expr#0..6=[{inputs}], expr#7=[200], expr#8=[>=($t6, $t7)], detail_id=[$t6], request_id=[$t0], item_name=[$t5], $condition=[$t8])
                        SqlrecEnumerableKvJoin(condition=[=($3, $4)], joinType=[inner])
                          SqlrecEnumerableKvJoin(condition=[=($0, $1)], joinType=[inner])
                            EnumerableTableScan(table=[[requests]])
                            EnumerableTableScan(table=[[default, users]])
                          EnumerableTableScan(table=[[default, items]])
                    EnumerableTableScan(table=[[default, details]])
                """, null).test(schema);
    }

    @Test
    @SilenceLoggers(SqlRecKvTable.class)
    void nonKeyFilterAloneCannotScanRedis() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        var bindable = NormalSqlCompiler.getNormalSqlBindable(
                "select name from items where cnt >= 200", schema, Consts.DEFAULT_SCHEMA_NAME);
        var failure = assertThrows(UnsupportedOperationException.class,
                () -> bindable.bind(new ExecuteContextImpl(schema)).toList());
        assertEquals("Redis scan requires a primary key equality predicate", failure.getMessage());
    }

    @Test
    void redisTableWithKnownKeyCanDriveTheJoin() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        assertQuery(schema, """
                select i.name
                from users driver
                join users u on driver.id = u.id
                join items i on u.cnt = i.id
                where driver.id = 1
                order by i.name
                """, List.of(new Object[]{"ItemA"}, new Object[]{"ItemB"}), 2);
    }

    @Test
    void emptyLeftNestedJoinProducesNoRows() throws Exception {
        CalciteSchema schema = complexJoinSchema();
        assertQuery(schema, """
                select x.id, d.name
                from (
                    select q.id, u.cnt as detail_id
                    from requests q join users u on q.id = u.id
                    where q.id = -1
                ) x
                left join details d on x.detail_id = d.id
                """, List.of(), 2);
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void comparesRedisLookupPredicatesAndJoinsWithInMemorySql(Mode mode) throws Exception {
        for (KeyType keyType : KeyType.values()) {
            var config = config(mode, "matrix_" + keyType.name(), "json", ConnectorSqlMatrix.fields(keyType));
            var table = openTable(config);
            ConnectorSqlMatrix.seedKeys(keyType).forEach(key -> keysToDelete.add(new RedisKey(config, key)));
            var schema = ConnectorSqlMatrix.schema(table);
            ConnectorSqlMatrix.seed(schema, keyType, false);
            ConnectorSqlMatrix.assertFilters(schema, keyType, true);
            ConnectorSqlMatrix.assertJoins(schema, keyType, true);
        }
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void checksRedisWriteVisibilityAndPartialMovesWithAndWithoutCache(Mode mode) throws Exception {
        for (boolean cacheEnabled : List.of(false, true)) {
            var config = config(mode, "matrix_writes_" + cacheEnabled, "json",
                    ConnectorSqlMatrix.fields(KeyType.BIGINT));
            config.maxCacheSize = cacheEnabled ? 32 : 0;
            config.cacheTtl = cacheEnabled ? 60 : 0;
            var table = openTable(config, 1, 2, 3, 10, 11, 20, 30, 31);
            var schema = ConnectorSqlMatrix.schema(table);
            ConnectorSqlMatrix.assertCachedWrites(schema, table, cacheEnabled);
            ConnectorSqlMatrix.check(schema, """
                    INSERT INTO matrix_items VALUES (10, 'first', 100), (20, 'second', 200), (30, 'third', 300)
                    """, 3L);
            Set<Object> oldKeys = Set.of(10L, 20L, 30L);
            table.getByPrimaryKey(oldKeys);
            assertEquals(cacheEnabled ? oldKeys : Set.of(), table.getCachedByPrimaryKey(oldKeys).keySet());

            var rows = (RedisCalciteTable.RedisCollection) table.getModifiableCollection();
            var failure = assertThrows(RuntimeException.class, () -> rows.replaceAll(
                    List.of(new Object[]{10L, "first", 100}, new Object[]{20L, "second", 200},
                            new Object[]{30L, "third", 300}),
                    List.of(new Object[]{11L, "moved", 100}, new Object[]{2L, "conflict", 200},
                            new Object[]{31L, "not applied", 300}), List.of(0, 1)));
            assertTrue(failure.getMessage().contains("destination key already exists"), failure::toString);
            assertTrue(table.getCachedByPrimaryKey(oldKeys).isEmpty());
            var stored = table.getByPrimaryKeyImpl(Set.of(2L, 10L, 11L, 20L, 30L, 31L));
            assertTrue(stored.get(10L).isEmpty());
            assertTrue(stored.get(31L).isEmpty());
            assertEquals("second", stored.get(20L).getFirst()[1]);
            assertEquals("third", stored.get(30L).getFirst()[1]);
            ConnectorSqlMatrix.check(schema, "SELECT label FROM matrix_items WHERE id = 11", "moved");
            ConnectorSqlMatrix.check(schema, "SELECT label FROM matrix_items WHERE id = 2", "occupied");
        }
    }

    private CalciteSchema complexJoinSchema() throws Exception {
        Map<String, Table> tables = Map.of(
                "users", uncachedTable("users", "json", 1, 2),
                "items", uncachedTable("items", "list", 10, 20),
                "details", uncachedTable("details", "json", 100, 200));
        CalciteSchema schema = sqlSchema(tables);

        execute(schema, "insert into users values (1, 'Alice', 10), (2, 'Bob', 20)");
        execute(schema, "insert into items values (10, 'ItemA', 100), (10, 'ItemB', 200), (20, 'ItemC', 300)");
        execute(schema, "insert into details values (100, 'DetailA', 1), (200, 'DetailB', 2)");
        execute(schema, "cache table requests as select 1 as id union all select 2 union all select 3 "
                + "union all select cast(null as integer)");
        return schema;
    }

    private static void execute(CalciteSchema schema, String sql) throws Exception {
        new SqlTestCase(sql, null).test(schema);
    }

    private static void assertQuery(CalciteSchema schema, String sql, List<Object[]> expected, int lookupCount) throws Exception {
        var bindable = NormalSqlCompiler.getNormalSqlBindable(sql, schema, Consts.DEFAULT_SCHEMA_NAME);
        assertEquals(lookupCount, bindable.getPhysicalPlan().lines()
                .filter(line -> line.contains("SqlrecEnumerableKvJoin(")).count(), bindable.getPhysicalPlan());
        var rows = bindable.bind(new ExecuteContextImpl(schema)).toList();
        DataCheckUtils.checkResultEqual(rows, expected);
    }

    private Table protobufTable(long... keys) {
        List<FieldSchema> fieldSchemas = new ArrayList<>();
        fieldSchemas.add(new FieldSchema("int64_value", "BIGINT"));
        fieldSchemas.add(new FieldSchema("string_value", "VARCHAR"));
        fieldSchemas.add(new FieldSchema("double_value", "DOUBLE"));
        fieldSchemas.add(new FieldSchema("bool_value", "BOOLEAN"));
        fieldSchemas.add(new FieldSchema("status", "VARCHAR"));
        fieldSchemas.add(new FieldSchema("repeated_int32", "ARRAY<INTEGER>"));
        fieldSchemas.add(new FieldSchema("repeated_string", "ARRAY<VARCHAR>"));
        return openTable(protobufConfig(Mode.SINGLE, "redis_proto", fieldSchemas), keys);
    }

    private RedisConfig protobufConfig(Mode mode, String name, List<FieldSchema> fieldSchemas) {
        RedisConfig config = config(mode, name, "json", fieldSchemas);
        config.format = "protobuf";
        config.protobufMessageClassName = "com.sqlrec.connectors.redis.proto.RedisAllTypes";
        config.cacheTtl = 0;
        return config;
    }

    private static final class InputTable extends SqlRecTable implements ScannableTable {
        @Override
        public @Nullable Enumerable<Object[]> scan(DataContext root) {
            return Linq4j.asEnumerable(new Object[][]{
                    {1, "Alice"},
                    {2, "Bob"},
                    {3, "Charlie"}
            });
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory typeFactory) {
            return typeFactory.builder()
                    .add("ID", SqlTypeName.INTEGER)
                    .add("NAME", SqlTypeName.VARCHAR, 20)
                    .build();
        }
    }

    @AfterEach
    void deleteFixtureKeys() {
        assertAll("Redis fixture cleanup", keysToDelete.stream().map(key -> () -> {
            BaseRedisWrapper<?, ?> client = RedisOptions.CLUSTER_MODE.equals(key.config().redisMode)
                    ? new RedisClusterWrapper() : new RedisWrapper();
            client.open(key.config().url);
            String redisKey = namespace + ":" + key.config().tableName + ":" + key.id();
            client.del(redisKey.getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);
        }));
    }

    private static CalciteSchema sqlSchema(Map<String, Table> tables) {
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema() {
            @Override
            protected Map<String, Table> getTableMap() {
                return tables;
            }
        });
        return schema;
    }

    private RedisCalciteTable rowTable(Mode mode, String name, String structure, long... keys) {
        return openTable(config(mode, name, structure, rowFields()), keys);
    }

    private RedisCalciteTable uncachedTable(String name, String structure, long... keys) {
        RedisConfig config = config(Mode.SINGLE, name, structure,
                List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("name", "VARCHAR"),
                        new FieldSchema("cnt", "INTEGER")));
        config.maxCacheSize = 0;
        config.cacheTtl = 0;
        return openTable(config, keys);
    }

    private RedisConfig config(RedisTarget target, String structure, List<FieldSchema> fields) {
        RedisConfig config = config(target.mode(), "lifecycle", structure, fields);
        config.url = target.url();
        return config;
    }

    private RedisCalciteTable openTable(RedisConfig config, long... keys) {
        RedisCalciteTable table = new RedisCalciteTable(config);
        for (long key : keys) {
            keysToDelete.add(new RedisKey(config, key));
        }
        return table;
    }

    private RedisConfig config(Mode mode, String name, String structure, List<FieldSchema> fields) {
        RedisConfig config = new RedisConfig();
        config.url = mode.url();
        config.redisMode = mode.redisMode;
        config.dataStructure = structure;
        config.database = namespace;
        config.tableName = name;
        config.fieldSchemas = fields;
        config.primaryKey = fields.getFirst().getName();
        config.primaryKeyIndex = 0;
        config.ttl = 300;
        config.maxListSize = 10;
        config.cacheTtl = 30;
        config.maxCacheSize = 100000;
        return config;
    }

    private static List<FieldSchema> rowFields() {
        return List.of(new FieldSchema("ID", "INTEGER"), new FieldSchema("NAME", "VARCHAR"),
                new FieldSchema("CNT", "INTEGER"));
    }

    private enum Mode {
        SINGLE("single", 30017),
        CLUSTER(RedisOptions.CLUSTER_MODE, 30040);

        private final String redisMode;
        private final int port;

        Mode(String redisMode, int port) {
            this.redisMode = redisMode;
            this.port = port;
        }

        String url() {
            return "redis://" + SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":" + port + "/0";
        }
    }

    private enum ScalarValue {
        INTEGER(100, "200", 200),
        BIGINT(9_007_199_254_740_993L, "-9007199254740993", -9_007_199_254_740_993L),
        DOUBLE(3.125d, "-2.5", -2.5d),
        BOOLEAN(true, "FALSE", false),
        VARCHAR("电影", "''", "");

        final Object initial;
        final String updatedSql;
        final Object updated;

        ScalarValue(Object initial, String updatedSql, Object updated) {
            this.initial = initial;
            this.updatedSql = updatedSql;
            this.updated = updated;
        }
    }

    private record RedisTarget(String name, Mode mode, String url) {
        @Override
        public String toString() {
            return name;
        }
    }

    private record RedisKey(RedisConfig config, Object id) {}
}
