package com.kafka.automation;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

/**
 * Basic Kafka automation test: produce a message and consume it.
 * Requires a running Kafka broker (Zookeeper or KRaft) at localhost:9092.
 */
public class KafkaProduceConsumeTest {

    private static final String TOPIC = "automation-test-topic";
    private static final String GROUP = "automation-test-group";

    private KafkaProducerHelper producer;
    private KafkaConsumerHelper consumer;

    @BeforeMethod
    public void setUp() {
        producer = new KafkaProducerHelper();
        consumer = new KafkaConsumerHelper(GROUP);
        consumer.subscribe(TOPIC);
    }


    @Test
    public void produceAndConsumeMessage() throws ExecutionException, InterruptedException {
        String key = "test-key";
        String value = "Hello Kafka Automation";

        Future<?> sendFuture = producer.send(TOPIC, key, value);
        sendFuture.get(); // Blocks until the send is acknowledged by the broker (so the message is in the topic before we poll).

        List<ConsumerRecord<String, String>> records = consumer.poll(Duration.ofSeconds(10));
        assertFalse(records.isEmpty(), "Should receive at least one record");
        System.out.println("consumer receives topic: "+records.get(0).topic());
        System.out.println("consumer receives key: "+records.get(0).key());
        System.out.println("consumer receives value: "+records.get(0).value());

        assertEquals(records.get(0).key(), key);
        assertEquals(records.get(0).value(), value);
    }



    @AfterMethod
    public void tearDown() {
        if (producer != null) producer.close();
        if (consumer != null) consumer.close();
    }
}