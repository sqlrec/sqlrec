package com.sqlrec.connectors.kafka;

import com.google.gson.JsonParser;
import com.google.protobuf.ByteString;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.schema.CacheTable;
import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.utils.JsonUtils;
import com.sqlrec.connectors.JsonColumnTypes;
import com.sqlrec.connectors.kafka.calcite.KafkaCalciteTable;
import com.sqlrec.connectors.kafka.config.KafkaConfig;
import com.sqlrec.connectors.kafka.utils.KafkaProducerUtils;
import com.sqlrec.connectors.redis.proto.RedisAllTypes;
import com.sqlrec.utils.SqlTestCase;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KafkaSqlTest {
    private static final String BOOTSTRAP_SERVERS = SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":30021";
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(15);

    private final String topic = "sqlrec_kafka_test_" + UUID.randomUUID();
    private AdminClient admin;

    private void createTopic() throws Exception {
        admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS));
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
    }

    @AfterEach
    void dropTopic() throws Exception {
        if (admin == null) {
            return;
        }
        try {
            KafkaProducerUtils.closeAll();
            if (admin.listTopics().names().get(30, TimeUnit.SECONDS).contains(topic)) {
                admin.deleteTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            }
        } finally {
            admin.close();
        }
    }

    @Test
    @Tag("integration")
    void insertUsesKafkaTableModifyAndPublishesJson() throws Exception {
        createTopic();
        CalciteSchema schema = schema("json", null, List.of(
                new FieldSchema("ID", "INTEGER"), new FieldSchema("NAME", "VARCHAR"), new FieldSchema("CNT", "INTEGER")));
        new SqlTestCase("insert into t1 (ID, NAME, CNT) values (1, 'Alice1', 1)",
                List.<Object[]>of(new Object[]{1L}), """
                LogicalTableModify(table=[[default, t1]], operation=[INSERT], flattened=[false])
                  LogicalValues(tuples=[[{ 1, 'Alice1', 1 }]])
                """, """
                SqlrecEnumerableTableModify(table=[[default, t1]], operation=[INSERT], flattened=[false])
                  EnumerableValues(tuples=[[{ 1, 'Alice1', 1 }]])
                """, null).test(schema);

        assertEquals(List.of(Map.of("ID", 1L, "NAME", "Alice1", "CNT", 1L)), readJson(1));
    }

    @Test
    @Tag("integration")
    void adaptsScalarArrayAndMapColumnsInJsonMessages() throws Exception {
        createTopic();
        CalciteSchema schema = schema("json", null, JsonColumnTypes.FIELDS);
        schema.add("typed_input", JsonColumnTypes.inputTable());
        new SqlTestCase("insert into t1 select * from typed_input order by id desc",
                List.<Object[]>of(new Object[]{2L})).test(schema);

        var expected = JsonParser.parseString(JsonColumnTypes.JSON).getAsJsonArray();
        var messages = readMessages(2).stream()
                .map(bytes -> JsonParser.parseString(new String(bytes, StandardCharsets.UTF_8)).getAsJsonObject())
                .toList();
        for (int i = 0; i < messages.size(); i++) {
            assertEquals(expected.get(i), messages.get(i));
        }
        // Gson's numeric equality can go through double. Verify the exact literals on the wire as well.
        var first = messages.getFirst();
        assertEquals("9007199254740993", first.get("id").getAsString());
        assertEquals("9007199254740993", first.getAsJsonArray("long_values").get(0).getAsString());
        assertEquals("12345678901234.1250", first.get("amount").getAsString());
        assertEquals("12345678901234.1250", first.getAsJsonArray("amounts").get(0).getAsString());
    }

    @Test
    @Tag("integration")
    void jsonBatchPreservesTypesAndOmitsNullFields() throws Exception {
        createTopic();
        CalciteSchema schema = schema("json", null, List.of(
                new FieldSchema("id", "BIGINT"), new FieldSchema("label", "VARCHAR"),
                new FieldSchema("score", "DOUBLE"), new FieldSchema("active", "BOOLEAN"),
                new FieldSchema("tags", "ARRAY<VARCHAR>"), new FieldSchema("counts", "MAP<VARCHAR, BIGINT>"),
                new FieldSchema("note", "VARCHAR")),
                new Object[]{9007199254740993L, "电影", 3.125d, true, List.of("a", "b"), Map.of("views", 7L), "shown"},
                new Object[]{9007199254740994L, "é", -0.5d, false, List.of("c"), Map.of("views", 0L), null});
        new SqlTestCase("insert into t1 select * from input_rows", List.<Object[]>of(new Object[]{2L})).test(schema);

        assertEquals(List.of(
                Map.of("id", 9007199254740993L, "label", "电影", "score", 3.125d, "active", true,
                        "tags", List.of("a", "b"), "counts", Map.of("views", 7L), "note", "shown"),
                Map.of("id", 9007199254740994L, "label", "é", "score", -0.5d, "active", false,
                        "tags", List.of("c"), "counts", Map.of("views", 0L))), readJson(2));
    }

    @Test
    @Tag("integration")
    void protobufPreservesWireTypesAndOptionalPresence() throws Exception {
        createTopic();
        CalciteSchema schema = schema("protobuf", RedisAllTypes.class.getName(), List.of(
                new FieldSchema("int64_value", "BIGINT"), new FieldSchema("bytes_value", "VARBINARY"),
                new FieldSchema("status", "VARCHAR"), new FieldSchema("repeated_int32", "ARRAY<INTEGER>"),
                new FieldSchema("repeated_bytes", "ARRAY<VARBINARY>"),
                new FieldSchema("attributes", "MAP<VARCHAR, BIGINT>"), new FieldSchema("optional_string", "VARCHAR")),
                new Object[]{9007199254740993L, new byte[]{0, 10, (byte) 255}, "ACTIVE", List.of(1, -2),
                        List.of(new byte[]{0, (byte) 255}, new byte[0]), Map.of("counter", 8L), ""},
                new Object[]{9007199254740994L, new byte[]{(byte) 128}, "DISABLED", List.of(0),
                        List.of(), Map.of("counter", 0L), null});
        new SqlTestCase("insert into t1 select * from input_rows", List.<Object[]>of(new Object[]{2L})).test(schema);

        List<byte[]> messages = readMessages(2);
        assertEquals(RedisAllTypes.newBuilder().setInt64Value(9007199254740993L)
                .setBytesValue(ByteString.fromHex("000aff")).setStatus(RedisAllTypes.Status.ACTIVE)
                .addRepeatedBytes(ByteString.fromHex("00ff")).addRepeatedBytes(ByteString.EMPTY)
                .addAllRepeatedInt32(List.of(1, -2)).putAttributes("counter", 8).setOptionalString("").build(),
                RedisAllTypes.parseFrom(messages.get(0)));
        assertEquals(RedisAllTypes.newBuilder().setInt64Value(9007199254740994L)
                .setBytesValue(ByteString.fromHex("80")).setStatus(RedisAllTypes.Status.DISABLED)
                .addRepeatedInt32(0).putAttributes("counter", 0).build(),
                RedisAllTypes.parseFrom(messages.get(1)));
    }

    @Test
    @Tag("integration")
    void insertsTheResultOfAJoinIntoKafka() throws Exception {
        createTopic();
        CalciteSchema schema = schema("json", null,
                List.of(new FieldSchema("id", "INTEGER"), new FieldSchema("label", "VARCHAR")),
                new Object[]{1, "match"}, new Object[]{2, "ignored"});
        new SqlTestCase("""
                insert into t1
                select r.id, r.label
                from input_rows r join (values (1), (3)) as allowed(id) on r.id = allowed.id
                """, List.<Object[]>of(new Object[]{1L})).test(schema);
        assertEquals(List.of(Map.of("id", 1L, "label", "match")), readJson(1));
    }

    @Test
    void rejectsReadsUpdatesAndDeletesWithoutConnectingToKafka() throws Exception {
        CalciteSchema schema = schema("json", null, List.of(new FieldSchema("id", "INTEGER")));
        for (String sql : List.of("select * from t1", "update t1 set id = 2 where id = 1",
                "delete from t1 where id = 1",
                "select seed.id from (values (1)) as seed(id) join t1 on seed.id = t1.id")) {
            new SqlTestCase(sql).setExpectedRootCause(new UnsupportedOperationException()).test(schema);
        }
    }

    private CalciteSchema schema(String format, String protobufClass, List<FieldSchema> fields, Object[]... rows) {
        KafkaConfig config = new KafkaConfig();
        config.bootstrapServers = BOOTSTRAP_SERVERS;
        config.topic = topic;
        config.format = format;
        config.protobufMessageClassName = protobufClass;
        config.fieldSchemas = fields;
        config.lingerMs = 50;

        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        var table = new KafkaCalciteTable(config);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("t1", table);
        if (rows.length > 0) {
            var inputFields = table.getRowType(new JavaTypeFactoryImpl()).getFieldList();
            schema.add("input_rows", new CacheTable("input_rows", Linq4j.asEnumerable(rows), inputFields));
        }
        return schema;
    }

    private List<Map<String, Object>> readJson(int count) {
        return readMessages(count).stream()
                .map(message -> JsonUtils.parseJsonToMap(new String(message, StandardCharsets.UTF_8)))
                .toList();
    }

    private List<byte[]> readMessages(int count) {
        KafkaProducerUtils.closeAll();
        try (var consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
                new StringDeserializer(), new ByteArrayDeserializer())) {
            TopicPartition partition = new TopicPartition(topic, 0);
            List<TopicPartition> partitions = List.of(partition);
            consumer.assign(partitions);
            consumer.seek(partition, 0);
            assertEquals((long) count, consumer.endOffsets(partitions, READ_TIMEOUT).get(partition));

            List<byte[]> messages = new ArrayList<>();
            long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();
            while (messages.size() < count && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(record -> messages.add(record.value()));
            }
            assertEquals(count, messages.size(), "All produced records must be readable");
            return messages;
        }
    }
}
