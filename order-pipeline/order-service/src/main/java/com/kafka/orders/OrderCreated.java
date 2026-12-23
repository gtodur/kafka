package com.kafka.orders;

// The event published to Kafka after an order is created. This JSON is the contract with the other services.
// currency may be null (events written before step 6b have none).
public record OrderCreated(String orderId, String customerId, String sku, int quantity, String currency) {
}
