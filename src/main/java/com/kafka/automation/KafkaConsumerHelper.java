package com.kafka.automation;

import com.kafka.automation.config.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * Helper for consuming messages in Kafka automation tests. Compatible with KRaft and Zookeeper brokers.
 */
public class KafkaConsumerHelper implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerHelper.class);

    private final KafkaConsumer<String, String> consumer;
    private final String bootstrapServers;

    public KafkaConsumerHelper(String groupId) {
        this(KafkaConfig.DEFAULT_BOOTSTRAP_SERVERS, groupId);
    }

    public KafkaConsumerHelper(String bootstrapServers, String groupId) {
        this.bootstrapServers = bootstrapServers;
        this.consumer = new KafkaConsumer<>(KafkaConfig.consumerConfig(bootstrapServers, groupId));
    }

    public void subscribe(String topic) {
        consumer.subscribe(Collections.singletonList(topic));
        log.debug("Consumer Subscribed to topic: {}", topic);
    }

    /**
     * Poll for records with the given timeout. Returns all records in the batch.
     */
    public List<ConsumerRecord<String, String>> poll(Duration timeout) {
        log.info("polling started with time "+timeout);
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        return StreamSupport.stream(records.spliterator(), false).collect(Collectors.toList());
    }

    @Override
    public void close() {
        if (consumer != null) {
            consumer.close();
        }
    }
}