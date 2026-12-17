package com.kafka.automation;

import com.kafka.automation.config.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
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
        log.debug("Subscribed to topic: {}", topic);
    }

    /**
     * Poll for records with the given timeout. Returns all records in the batch.
     */
    public List<ConsumerRecord<String, String>> poll(Duration timeout) {
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        return StreamSupport.stream(records.spliterator(), false).collect(Collectors.toList());
    }

    /**
     * Poll repeatedly until a record matching {@code matcher} arrives or {@code timeout} elapses.
     * A single poll can return empty while the consumer is still joining its group and getting
     * partitions assigned, so tests should wait with this rather than one fixed poll.
     */
    public Optional<ConsumerRecord<String, String>> pollUntil(Predicate<ConsumerRecord<String, String>> matcher,
                                                               Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                if (matcher.test(record)) {
                    log.debug("Matched record topic={} partition={} offset={}", record.topic(), record.partition(), record.offset());
                    return Optional.of(record);
                }
            }
        }
        return Optional.empty();
    }

    /**
     * Value of a message header as text (UTF-8), or null if the header is missing.
     * If the header appears more than once, the last one wins, as Kafka clients usually treat it.
     */
    public static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    @Override
    public void close() {
        if (consumer != null) {
            consumer.close();
        }
    }
}
