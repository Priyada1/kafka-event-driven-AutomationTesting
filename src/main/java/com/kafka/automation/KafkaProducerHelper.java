package com.kafka.automation;

import com.kafka.automation.config.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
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

    @Override
    public void close() {
        if (producer != null) {
            producer.flush();
            producer.close();
        }
    }
}
