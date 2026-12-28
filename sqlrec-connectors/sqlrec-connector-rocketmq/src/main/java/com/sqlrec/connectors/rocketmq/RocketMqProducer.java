package com.sqlrec.connectors.rocketmq;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;

import java.io.IOException;
import java.util.UUID;

public final class RocketMqProducer {
    private RocketMqProducer() {
    }

    public static MQProducer start(RocketMqSinkOptions options) throws IOException {
        DefaultMQProducer producer = new DefaultMQProducer(options.group);
        producer.setNamesrvAddr(options.endpoints);
        // RocketMQ otherwise pools clients by process identity, even across different NameServers.
        producer.setInstanceName(UUID.randomUUID().toString());
        try {
            producer.start();
            return producer;
        } catch (MQClientException e) {
            producer.shutdown();
            throw new IOException("Failed to start RocketMQ producer for " + options.endpoints, e);
        }
    }

    public static void send(MQProducer producer, Message message) throws IOException, InterruptedException {
        SendResult result;
        try {
            result = producer.send(message);
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to send to RocketMQ topic " + message.getTopic(), e);
        }
        if (result == null || result.getSendStatus() != SendStatus.SEND_OK) {
            throw new IOException("RocketMQ did not confirm the send to topic " + message.getTopic()
                    + " (" + (result == null ? "no result" : result.getSendStatus()) + ")");
        }
    }
}
