package com.kafka.automation.config;

import java.util.HashMap;
import java.util.Map;

/**
 * Central configuration for Kafka clients. Works with both Zookeeper and KRaft brokers.
 * Bootstrap server is the same (e.g. localhost:9092).
 */
public final class KafkaConfig {

    public static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";

    private KafkaConfig() {}

    /**
     * Base producer properties for automation tests.
     */
    public static Map<String, Object> producerConfig(String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put("bootstrap.servers", bootstrapServers != null ? bootstrapServers : DEFAULT_BOOTSTRAP_SERVERS);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("acks", "all");
        props.put("retries", 3);
        return props;
    }

    /**
     * Base consumer properties for automation tests.
     */
    public static Map<String, Object> consumerConfig(String bootstrapServers, String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put("bootstrap.servers", bootstrapServers != null ? bootstrapServers : DEFAULT_BOOTSTRAP_SERVERS);
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("group.id", groupId != null ? groupId : "kafka-automation-consumer");
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "true");
        return props;
    }
}
