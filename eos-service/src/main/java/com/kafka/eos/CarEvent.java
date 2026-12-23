package com.kafka.eos;

// This service's own copy of the message shape. Services share the JSON contract, not classes.
public record CarEvent(String id, String make, String model, int year, String eventType) {
}
