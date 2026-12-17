package com.kafka.automation;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

/**
 * Basic Kafka automation test: produce a message and consume it.
 * Requires a running Kafka broker (Zookeeper or KRaft) at localhost:9092.
 */
public class KafkaProduceConsumeTest {

    private static final String TOPIC = "automation-test-topic";
    private static final String GROUP_PREFIX = "automation-test-group-";
    private static final Duration RECEIVE_TIMEOUT = Duration.ofSeconds(30);

    private KafkaProducerHelper producer;
    private KafkaConsumerHelper consumer;

    @BeforeMethod
    public void setUp() {
        producer = new KafkaProducerHelper();
        // Fresh group per run so no committed offsets or leftovers from earlier runs affect this one.
        consumer = new KafkaConsumerHelper(GROUP_PREFIX + UUID.randomUUID());
        consumer.subscribe(TOPIC);
    }

    @AfterMethod
    public void tearDown() {
        if (producer != null) producer.close();
        if (consumer != null) consumer.close();
    }

    @Test
    public void produceAndConsumeMessage() throws ExecutionException, InterruptedException {
        // Unique per run, so we only ever match the message this run sent.
        String key = "test-key-" + UUID.randomUUID();
        String value = "Hello Kafka Automation";

        Future<?> sendFuture = producer.send(TOPIC, key, value);
        sendFuture.get();

        Optional<ConsumerRecord<String, String>> received =
                consumer.pollUntil(r -> key.equals(r.key()), RECEIVE_TIMEOUT);
        assertTrue(received.isPresent(),
                "Did not receive message with key " + key + " within " + RECEIVE_TIMEOUT);

        ConsumerRecord<String, String> record = received.get();
        System.out.println("consumer receives topic: " + record.topic());
        System.out.println("consumer receives key: " + record.key());
        System.out.println("consumer receives value: " + record.value());

        assertEquals(record.key(), key);
        assertEquals(record.value(), value);
    }
}