package com.kafka.orders;

// What the client sends to POST /orders/...
// currency is optional (step 6b): it is only published when the v2 schema is in use, and defaults to EUR.
public record CreateOrderRequest(String customerId, String sku, int quantity, String currency) {
}
