package com.kafka.automation.model;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Example business event: an order placed in a shop. Sent to Kafka as a JSON message value, e.g.
 * <pre>
 * {"orderId":"ord-123","customerId":"cust-42","amount":149.99,"currency":"USD","status":"PLACED"}
 * </pre>
 * The JSON field names are the contract between producer and consumers, so tests check them too.
 */
@JsonPropertyOrder({"orderId", "customerId", "amount", "currency", "status"})
public class OrderEvent {

    private String orderId;
    private String customerId;
    private BigDecimal amount;
    private String currency;
    private String status;

    /** Needed by Jackson to read JSON into an object. */
    public OrderEvent() {}

    public OrderEvent(String orderId, String customerId, BigDecimal amount, String currency, String status) {
        this.orderId = orderId;
        this.customerId = customerId;
        this.amount = amount;
        this.currency = currency;
        this.status = status;
    }

    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }

    public String getCustomerId() { return customerId; }
    public void setCustomerId(String customerId) { this.customerId = customerId; }

    public BigDecimal getAmount() { return amount; }
    public void setAmount(BigDecimal amount) { this.amount = amount; }

    public String getCurrency() { return currency; }
    public void setCurrency(String currency) { this.currency = currency; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof OrderEvent)) return false;
        OrderEvent that = (OrderEvent) o;
        // compareTo so 149.99 and 149.990 count as the same amount
        boolean sameAmount = amount == null ? that.amount == null
                : that.amount != null && amount.compareTo(that.amount) == 0;
        return sameAmount
                && Objects.equals(orderId, that.orderId)
                && Objects.equals(customerId, that.customerId)
                && Objects.equals(currency, that.currency)
                && Objects.equals(status, that.status);
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId, customerId, amount == null ? null : amount.stripTrailingZeros(), currency, status);
    }

    @Override
    public String toString() {
        return "OrderEvent{orderId=" + orderId + ", customerId=" + customerId + ", amount=" + amount
                + ", currency=" + currency + ", status=" + status + "}";
    }
}
