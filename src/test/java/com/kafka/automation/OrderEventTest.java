package com.kafka.automation;

import com.fasterxml.jackson.databind.JsonNode;
import com.kafka.automation.model.OrderEvent;
import com.kafka.automation.support.KafkaTestEnvironment;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.assertTrue;

/**
 * Tests with a real business event: an {@link OrderEvent} sent as JSON, with the headers
 * (correlationId, eventType, contentType) that services use to route and trace messages.
 */
public class OrderEventTest {

    private static final String TOPIC = "orders-test-topic";
    private static final Duration RECEIVE_TIMEOUT = Duration.ofSeconds(30);

    private KafkaProducerHelper producer;
    private KafkaConsumerHelper consumer;

    @BeforeMethod
    public void setUp() {
        String bootstrapServers = KafkaTestEnvironment.bootstrapServers();
        producer = new KafkaProducerHelper(bootstrapServers);
        consumer = new KafkaConsumerHelper(bootstrapServers, "order-event-test-" + UUID.randomUUID());
        consumer.subscribe(TOPIC);
    }

    @AfterMethod
    public void tearDown() {
        if (producer != null) producer.close();
        if (consumer != null) consumer.close();
    }

    @Test
    public void orderEventArrivesUnchanged() throws Exception {
        OrderEvent sent = newOrder();

        ConsumerRecord<String, String> record = sendAndReceive(sent, standardHeaders(UUID.randomUUID().toString()));
        OrderEvent received = KafkaJson.fromJson(record.value(), OrderEvent.class);

        System.out.println("consumer receives order: " + received);
        assertEquals(record.key(), sent.getOrderId(), "message key should be the order id");
        assertEquals(received, sent);
    }

    @Test
    public void orderEventMatchesJsonContract() throws Exception {
        OrderEvent sent = newOrder();

        ConsumerRecord<String, String> record = sendAndReceive(sent, standardHeaders(UUID.randomUUID().toString()));
        JsonNode json = KafkaJson.tree(record.value());

        System.out.println("consumer receives JSON: " + record.value());
        List<String> fields = new ArrayList<>();
        json.fieldNames().forEachRemaining(fields::add);
        assertEquals(fields, List.of("orderId", "customerId", "amount", "currency", "status"),
                "JSON fields (names and order) are the contract consumers rely on");
        assertTrue(json.get("orderId").isTextual(), "orderId should be a string");
        assertTrue(json.get("amount").isNumber(), "amount should be a number, not a string");
        assertEquals(json.get("amount").decimalValue().compareTo(new BigDecimal("149.99")), 0);
        assertEquals(json.get("currency").asText(), "USD");
        assertEquals(json.get("status").asText(), "PLACED");
    }

    @Test
    public void headersArriveWithTheMessage() throws Exception {
        String correlationId = UUID.randomUUID().toString();

        ConsumerRecord<String, String> record = sendAndReceive(newOrder(), standardHeaders(correlationId));

        System.out.println("consumer receives headers: correlationId=" + KafkaConsumerHelper.header(record, "correlationId")
                + ", eventType=" + KafkaConsumerHelper.header(record, "eventType")
                + ", contentType=" + KafkaConsumerHelper.header(record, "contentType"));
        assertEquals(KafkaConsumerHelper.header(record, "correlationId"), correlationId,
                "correlationId must be passed through unchanged so a request can be traced");
        assertEquals(KafkaConsumerHelper.header(record, "eventType"), "OrderPlaced");
        assertEquals(KafkaConsumerHelper.header(record, "contentType"), "application/json");
        assertNull(KafkaConsumerHelper.header(record, "notSentHeader"), "a header that was not sent should be missing");
    }

    @Test
    public void unknownJsonFieldIsRejected() {
        String changedContract = "{\"orderId\":\"ord-1\",\"customerId\":\"cust-1\",\"amount\":10.00,"
                + "\"currency\":\"USD\",\"status\":\"PLACED\",\"discountCode\":\"SAVE10\"}";

        IllegalArgumentException error = expectThrows(IllegalArgumentException.class,
                () -> KafkaJson.fromJson(changedContract, OrderEvent.class));
        assertNotNull(error.getMessage());
        assertTrue(error.getMessage().contains("not a valid OrderEvent"), error.getMessage());
    }

    private OrderEvent newOrder() {
        // Unique order id per test: it is also the message key, so only this test's message matches.
        return new OrderEvent("ord-" + UUID.randomUUID(), "cust-42", new BigDecimal("149.99"), "USD", "PLACED");
    }

    private Map<String, String> standardHeaders(String correlationId) {
        Map<String, String> headers = new HashMap<>();
        headers.put("correlationId", correlationId);
        headers.put("eventType", "OrderPlaced");
        headers.put("contentType", "application/json");
        return headers;
    }

    private ConsumerRecord<String, String> sendAndReceive(OrderEvent order, Map<String, String> headers) throws Exception {
        producer.sendJson(TOPIC, order.getOrderId(), order, headers).get();

        Optional<ConsumerRecord<String, String>> received =
                consumer.pollUntil(r -> order.getOrderId().equals(r.key()), RECEIVE_TIMEOUT);
        assertTrue(received.isPresent(),
                "Did not receive order " + order.getOrderId() + " within " + RECEIVE_TIMEOUT);
        return received.get();
    }
}
