package com.sqlrec.connectors.rocketmq;

import com.sqlrec.common.config.ConfigOption;
import com.sqlrec.common.schema.FieldSchema;
import org.apache.rocketmq.common.message.Message;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Resolves the producer settings and per-row delivery time. */
public final class RocketMqSinkOptions {
    static final long MAX_DELAY_MS = Duration.ofHours(24).toMillis();

    public static final ConfigOption<String> ENDPOINTS = option("rocketmq.client.endpoints", "NameServer addresses");
    public static final ConfigOption<String> TOPIC = option("rocketmq.sink.topic", "RocketMQ topic");
    public static final ConfigOption<String> GROUP = option("rocketmq.sink.group", "RocketMQ producer group");
    public static final ConfigOption<String> DELAY_COLUMN = option(
            "rocketmq.sink.delay-ms.column", "BIGINT column containing a relative delay in milliseconds");
    public static final ConfigOption<String> DELIVER_AT_COLUMN = option(
            "rocketmq.sink.deliver-at.column", "BIGINT column containing a Unix timestamp in milliseconds");
    public static final ConfigOption<String> FORMAT = new ConfigOption<>(
            "format", "json", "Message body format", List.of("json"), String.class);

    public final String endpoints;
    public final String topic;
    public final String group;
    public final int timeColumnIndex;
    private final String timeColumn;
    private final boolean relative;

    public RocketMqSinkOptions(Map<String, String> options, List<FieldSchema> fields) {
        endpoints = requireNonBlank(ENDPOINTS.getValue(options), ENDPOINTS);
        topic = requireNonBlank(TOPIC.getValue(options), TOPIC);
        group = requireNonBlank(GROUP.getValue(options), GROUP);
        FORMAT.getValue(options);

        String delayColumn = DELAY_COLUMN.getValueOrNull(options);
        String deliverAt = DELIVER_AT_COLUMN.getValueOrNull(options);
        if (delayColumn != null && deliverAt != null) {
            throw new IllegalArgumentException(DELAY_COLUMN.getKey() + " and "
                    + DELIVER_AT_COLUMN.getKey() + " are mutually exclusive");
        }
        relative = delayColumn != null;
        timeColumn = relative ? delayColumn : deliverAt;
        timeColumnIndex = timeColumn == null ? -1 : findTimeColumn(
                fields, requireNonBlank(timeColumn, relative ? DELAY_COLUMN : DELIVER_AT_COLUMN));
    }

    public Message createMessage(byte[] body, Long time, long now) {
        Message message = new Message(topic, body);
        if (timeColumnIndex < 0) {
            return message;
        }
        if (time == null || time <= 0) {
            throw new IllegalArgumentException("RocketMQ time column " + timeColumn + " must contain a positive BIGINT");
        }
        long delay = relative ? time : time - now;
        if (delay > MAX_DELAY_MS) {
            throw new IllegalArgumentException("RocketMQ time column " + timeColumn + " exceeds the 24-hour limit");
        }
        // A past absolute timestamp is still a DELAY message. The broker makes it available immediately.
        message.setDeliverTimeMs(relative ? Math.addExact(now, time) : time);
        return message;
    }

    private static int findTimeColumn(List<FieldSchema> fields, String name) {
        for (int i = 0; i < fields.size(); i++) {
            FieldSchema field = fields.get(i);
            if (field.getName().equals(name)) {
                if (!"BIGINT".equalsIgnoreCase(field.getType())
                        && !"BIGINT NOT NULL".equalsIgnoreCase(field.getType())) {
                    throw new IllegalArgumentException("RocketMQ time column " + name + " must be BIGINT");
                }
                return i;
            }
        }
        throw new IllegalArgumentException("RocketMQ time column " + name + " must name a physical column");
    }

    private static ConfigOption<String> option(String key, String description) {
        return new ConfigOption<>(key, null, description, null, String.class);
    }

    private static String requireNonBlank(String value, ConfigOption<String> option) {
        if (value.isBlank()) {
            throw new IllegalArgumentException(option.getKey() + " must not be blank");
        }
        return value;
    }
}
