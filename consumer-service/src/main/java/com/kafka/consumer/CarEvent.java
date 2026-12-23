package com.kafka.consumer;

// The consumer's own copy of the message shape. The two services share no code, only the JSON contract.
public record CarEvent(String id, String make, String model, int year, String eventType) {
}
