package com.kafka.orders;

import java.util.UUID;

// One unpublished outbox row, as read by the publisher.
public record OutboxRow(UUID id, String aggregateId, String payload) {
}
