package com.sqlrec.connectors.rocketmq;

import com.google.gson.JsonParser;
import com.sqlrec.common.internal.utils.HiveTableUtils;
import com.sqlrec.db.local.SqlFileSchemaAccess;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import com.sqlrec.utils.SqlTestCase;
import com.sqlrec.utils.TableFactoryUtils;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RocketMqSqlUnitTest {
    private static final String DDL = "CREATE TABLE events (id BIGINT, delivery BIGINT) WITH ("
            + "'connector'='rocketmq', 'rocketmq.client.endpoints'='localhost:9876', "
            + "'rocketmq.sink.topic'='test-events', 'rocketmq.sink.group'='test-rocketmq-sql', "
            + "'rocketmq.sink.deliver-at.column'='%s')";

    @Test
    void insertsUseTheRegisteredConnectorAndRequireBrokerAcknowledgments() throws Exception {
        var catalog = new SqlFileSchemaAccess(List.of(SqlRecSqlParser.parse(DDL.formatted("delivery"))), List.of());
        var table = TableFactoryUtils.getTableFromHmsTable(catalog.getTable("default", "events"));
        CalciteSchema schema = CalciteSchema.createRootSchema(false);
        schema.add("default", new AbstractSchema()).add("events", table);
        long delivery = System.currentTimeMillis() + 30_000;
        var ack = new SendResult();
        ack.setSendStatus(SendStatus.SEND_OK);

        try (var clients = mockConstruction(DefaultMQProducer.class, (producer, context) ->
                when(producer.send(any(Message.class))).thenReturn(ack))) {
            new SqlTestCase("INSERT INTO events VALUES (1, " + delivery + ")",
                    List.<Object[]>of(new Object[]{1L})).test(schema);
            new SqlTestCase("INSERT INTO events SELECT CAST(2 AS BIGINT), " + delivery,
                    List.<Object[]>of(new Object[]{1L})).test(schema);

            assertEquals(1, clients.constructed().size());
            ArgumentCaptor<Message> messages = ArgumentCaptor.forClass(Message.class);
            verify(clients.constructed().get(0), times(2)).send(messages.capture());
            for (Message message : messages.getAllValues()) {
                assertEquals("test-events", message.getTopic());
                assertEquals(delivery, message.getDeliverTimeMs());
                var body = JsonParser.parseString(new String(message.getBody(), StandardCharsets.UTF_8)).getAsJsonObject();
                assertEquals(delivery, body.get("delivery").getAsLong());
            }

            var timedOut = new SendResult();
            timedOut.setSendStatus(SendStatus.FLUSH_DISK_TIMEOUT);
            when(clients.constructed().get(0).send(any(Message.class))).thenReturn(timedOut);
            new SqlTestCase("INSERT INTO events VALUES (3, " + delivery + ")")
                    .setExpectedRootCause(new IOException("FLUSH_DISK_TIMEOUT")).test(schema);
        }
    }

    @Test
    void factoryRejectsAnUnknownDeliveryColumnWhenLoadingTheTable() throws Exception {
        var statement = SqlRecSqlParser.parse(DDL.formatted("missing"));
        var catalog = new SqlFileSchemaAccess(List.of(statement), List.of());
        var metadata = HiveTableUtils.getConnectorTableMetadata(catalog.getTable("default", "events"));
        var factory = TableFactoryUtils.getTableFactory("rocketmq");
        var failure = assertThrows(IllegalArgumentException.class, () -> factory.createTable(metadata));
        assertTrue(failure.getMessage().contains("missing"));
    }
}
