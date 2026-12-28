package com.sqlrec.connectors.rocketmq;

import com.google.gson.JsonParser;
import com.sqlrec.common.config.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.db.local.SqlFileSchemaAccess;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.utils.SqlTestCase;
import com.sqlrec.utils.TableFactoryUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

@Tag("integration")
class RocketMqIntegrationTest {
    private static final String NAMESERVER = SqlRecConfigs.DEFAULT_TEST_IP.getValue() + ":"
            + System.getenv().getOrDefault("ROCKETMQ_NAMESRV_PORT", "30045");
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(30);
    // Allow for the one-second timer wheel and small clock differences between the JVM and Broker.
    private static final long TIMER_TOLERANCE_MS = 2_000;

    private final String topic = "sqlrec-rocketmq-test-" + UUID.randomUUID();
    private DefaultMQAdminExt admin;
    private DefaultLitePullConsumer consumer;
    private String brokerAddress;

    @Test
    void writesAnOrdinaryMessage() throws Exception {
        CalciteSchema schema = createSink(null);
        insert(schema, "VALUES (1001, 0)");
        assertPayload(readMessage(), 0);
    }

    @Test
    void writesADelayedMessage() throws Exception {
        CalciteSchema schema = createSink("rocketmq.sink.delay-ms.column");
        long delay = 6_000;
        insert(schema, "SELECT CAST(1001 AS BIGINT), CAST(" + delay + " AS BIGINT)");

        MessageExt message = readMessage();
        assertPayload(message, delay);
        assertTrue(message.getStoreTimestamp() >= message.getBornTimestamp() + delay - TIMER_TOLERANCE_MS,
                "The Broker stored the message before its relative delivery time");
    }

    @Test
    void writesAScheduledMessage() throws Exception {
        CalciteSchema schema = createSink("rocketmq.sink.deliver-at.column");
        long deliverAt = System.currentTimeMillis() + 10_000;
        insert(schema, "VALUES (1001, " + deliverAt + ")");

        MessageExt message = readMessage();
        assertPayload(message, deliverAt);
        assertTrue(message.getBornTimestamp() < deliverAt - TIMER_TOLERANCE_MS,
                "The test must publish before the scheduled delivery time");
        assertTrue(message.getStoreTimestamp() >= deliverAt - TIMER_TOLERANCE_MS,
                "The Broker stored the message before its scheduled delivery time");
    }

    private CalciteSchema createSink(String timeOption) throws Exception {
        admin = new DefaultMQAdminExt();
        admin.setNamesrvAddr(NAMESERVER);
        admin.setInstanceName(topic + "-admin");
        admin.start();
        var broker = admin.examineBrokerClusterInfo().getBrokerAddrTable().get("sqlrec-broker");
        assertNotNull(broker, "Expected the sqlrec-broker deployment at " + NAMESERVER);
        brokerAddress = broker.getBrokerAddrs().get(0L);
        assertNotNull(brokerAddress, "Expected a primary Broker at " + NAMESERVER);

        TopicConfig config = new TopicConfig(topic);
        config.setReadQueueNums(1);
        config.setWriteQueueNums(1);
        config.setAttributes(Map.of("+message.type", timeOption == null ? "NORMAL" : "DELAY"));
        admin.createAndUpdateTopicConfig(brokerAddress, config);

        consumer = new DefaultLitePullConsumer("sqlrec-rocketmq-integration-reader");
        consumer.setInstanceName(topic + "-reader");
        consumer.setNamesrvAddr(NAMESERVER);
        consumer.setAutoCommit(false);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.start();
        consumer.assign(consumer.fetchMessageQueues(topic));

        String deliveryOption = timeOption == null ? "" : ", '%s'='delivery'".formatted(timeOption);
        String ddl = """
                CREATE TABLE events (id BIGINT, delivery BIGINT) WITH (
                  'connector'='rocketmq', 'rocketmq.client.endpoints'='%s',
                  'rocketmq.sink.topic'='%s', 'rocketmq.sink.group'='sqlrec-rocketmq-integration-writer'%s)
                """.formatted(NAMESERVER, topic, deliveryOption);
        var catalog = new SqlFileSchemaAccess(List.of(SqlRecSqlParser.parse(ddl)), List.of());
        var table = TableFactoryUtils.getTableFromHmsTable(catalog.getTable(Consts.DEFAULT_SCHEMA_NAME, "events"));
        assertNotNull(table);
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add(Consts.DEFAULT_SCHEMA_NAME, new AbstractSchema()).add("events", table);
        return schema;
    }

    private static void insert(CalciteSchema schema, String rows) throws Exception {
        new SqlTestCase("INSERT INTO events " + rows, List.<Object[]>of(new Object[]{1L})).test(schema);
    }

    private MessageExt readMessage() {
        long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            List<MessageExt> messages = consumer.poll(250);
            if (!messages.isEmpty()) {
                return messages.getFirst();
            }
        }
        return fail("No message received from RocketMQ topic " + topic);
    }

    private static void assertPayload(MessageExt message, long delivery) {
        var json = JsonParser.parseString(new String(message.getBody(), StandardCharsets.UTF_8)).getAsJsonObject();
        assertEquals(1001, json.get("id").getAsLong());
        assertEquals(delivery, json.get("delivery").getAsLong());
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (consumer != null) {
            consumer.shutdown();
        }
        if (admin != null) {
            try {
                if (brokerAddress != null) {
                    admin.deleteTopicInBroker(Set.of(brokerAddress), topic);
                    admin.deleteTopicInNameServer(Set.of(NAMESERVER), topic);
                }
            } finally {
                admin.shutdown();
            }
        }
    }
}
