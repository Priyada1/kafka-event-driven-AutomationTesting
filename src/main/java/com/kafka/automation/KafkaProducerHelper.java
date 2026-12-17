package com.kafka.automation;

import com.kafka.automation.config.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.Future;

/**
 * Helper for producing messages in Kafka automation tests. Compatible with KRaft and Zookeeper brokers.
 */
public class KafkaProducerHelper implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerHelper.class);

    private final KafkaProducer<String, String> producer;
    private final String bootstrapServers;

    public KafkaProducerHelper() {
        this(KafkaConfig.DEFAULT_BOOTSTRAP_SERVERS);
    }

    public KafkaProducerHelper(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
        this.producer = new KafkaProducer<>(KafkaConfig.producerConfig(bootstrapServers));
    }

    /**
     * Send a message to the given topic. Keys and values are strings.
     */
    public Future<RecordMetadata> send(String topic, String key, String value) {
        return send(topic, key, value, Collections.emptyMap());
    }

    /**
     * Send a message with headers, e.g. {@code correlationId} and {@code eventType}.
     * Header values are written as UTF-8 bytes.
     */
    public Future<RecordMetadata> send(String topic, String key, String value, Map<String, String> headers) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        headers.forEach((name, headerValue) ->
                record.headers().add(name, headerValue == null ? null : headerValue.getBytes(StandardCharsets.UTF_8)));
        return producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Send failed for topic={} key={}", topic, key, exception);
            } else {
                log.debug("Sent to topic={} partition={} offset={}", metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }

    public Future<RecordMetadata> send(String topic, String value) {
        return send(topic, null, value);
    }

    /**
     * Send an event object (e.g. an {@code OrderEvent}) as a JSON message value, with headers.
     */
    public Future<RecordMetadata> sendJson(String topic, String key, Object event, Map<String, String> headers) {
        return send(topic, key, KafkaJson.toJson(event), headers);
    }

    @Override
    public void close() {
        if (producer != null) {
            producer.flush();
            producer.close();
        }
    }
}
