package com.kafka.producer;

// The shape of the message. A record is a compact immutable class; Jackson maps JSON fields to these names.
public record CarEvent(String id, String make, String model, int year, String eventType) {
}
