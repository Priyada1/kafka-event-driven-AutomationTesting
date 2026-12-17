package com.kafka.automation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Converts event objects to and from JSON message values. Messages stay plain strings on the wire,
 * so they can still be read with the console consumer.
 */
public final class KafkaJson {

    /**
     * Fails on JSON fields the class does not know, so a producer that renames or adds a field
     * breaks the test instead of being silently ignored.
     */
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    private KafkaJson() {}

    public static String toJson(Object event) {
        try {
            return MAPPER.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Could not write event as JSON: " + event, e);
        }
    }

    public static <T> T fromJson(String json, Class<T> type) {
        try {
            return MAPPER.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Message is not a valid " + type.getSimpleName() + ": " + json, e);
        }
    }

    /** Raw JSON tree, for checking field names and types (the message contract). */
    public static JsonNode tree(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Message is not valid JSON: " + json, e);
        }
    }
}
