package com.sqlrec.connectors.rocketmq;

import com.sqlrec.common.schema.FieldSchema;
import org.apache.rocketmq.common.message.Message;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RocketMqSinkOptionsTest {
    private static final long NOW = 1_800_000_000_000L;
    private static final List<FieldSchema> FIELDS = List.of(
            new FieldSchema("id", "INTEGER"), new FieldSchema("delivery", "BIGINT NOT NULL"));
    private static final Map<String, String> REQUIRED = Map.of(
            "rocketmq.client.endpoints", "localhost:9876", "rocketmq.sink.topic", "events",
            "rocketmq.sink.group", "test-producers");

    @Test
    void ordinaryMessagesHaveNoDeliveryTimestamp() {
        byte[] body = {1, 2};
        Message message = new RocketMqSinkOptions(REQUIRED, FIELDS).createMessage(body, null, NOW);
        assertEquals("events", message.getTopic());
        assertArrayEquals(body, message.getBody());
        assertEquals(0, message.getDeliverTimeMs());
    }

    @Test
    void relativeDelayResolvesToAnAbsoluteTimestamp() {
        RocketMqSinkOptions options = options("rocketmq.sink.delay-ms.column");
        assertEquals(1, options.timeColumnIndex);
        assertDeliveryTime(options, 1234, NOW + 1234);
        assertDeliveryTime(options, RocketMqSinkOptions.MAX_DELAY_MS, NOW + RocketMqSinkOptions.MAX_DELAY_MS);
    }

    @Test
    void absoluteTimestampIsPreservedEvenWhenDue() {
        RocketMqSinkOptions options = options("rocketmq.sink.deliver-at.column");
        assertDeliveryTime(options, NOW + 1234, NOW + 1234);
        assertDeliveryTime(options, NOW, NOW);
        assertDeliveryTime(options, NOW - 1234, NOW - 1234);
    }

    @Test
    void rejectsInvalidRowValues() {
        for (String key : List.of("rocketmq.sink.delay-ms.column", "rocketmq.sink.deliver-at.column")) {
            RocketMqSinkOptions options = options(key);
            for (Long value : new Long[]{null, 0L, -1L, Long.MAX_VALUE}) {
                assertThrows(IllegalArgumentException.class, () -> options.createMessage(new byte[0], value, NOW));
            }
        }
        RocketMqSinkOptions absolute = options("rocketmq.sink.deliver-at.column");
        assertThrows(IllegalArgumentException.class,
                () -> absolute.createMessage(new byte[0], NOW + RocketMqSinkOptions.MAX_DELAY_MS + 1, NOW));
    }

    @Test
    void rejectsConflictingOptionsAndInvalidColumns() {
        Map<String, String> properties = new HashMap<>(REQUIRED);
        properties.put("rocketmq.sink.delay-ms.column", "delivery");
        properties.put("rocketmq.sink.deliver-at.column", "delivery");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> new RocketMqSinkOptions(properties, FIELDS))
                .getMessage().contains("mutually exclusive"));
        properties.remove("rocketmq.sink.deliver-at.column");
        properties.put("rocketmq.sink.delay-ms.column", "id");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> new RocketMqSinkOptions(properties, FIELDS))
                .getMessage().contains("must be BIGINT"));
        properties.put("rocketmq.sink.delay-ms.column", "missing");
        assertTrue(assertThrows(IllegalArgumentException.class, () -> new RocketMqSinkOptions(properties, FIELDS))
                .getMessage().contains("physical column"));
    }

    private static RocketMqSinkOptions options(String key) {
        Map<String, String> properties = new HashMap<>(REQUIRED);
        properties.put(key, "delivery");
        return new RocketMqSinkOptions(properties, FIELDS);
    }

    private static void assertDeliveryTime(RocketMqSinkOptions options, long value, long expectedTime) {
        assertEquals(expectedTime, options.createMessage(new byte[0], value, NOW).getDeliverTimeMs());
    }
}
