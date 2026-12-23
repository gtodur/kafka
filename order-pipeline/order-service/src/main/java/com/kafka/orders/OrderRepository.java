package com.kafka.orders;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

// Plain SQL through JdbcClient, so every statement and its transaction boundary is visible.
@Repository
public class OrderRepository {

	private final JdbcClient jdbc;

	public OrderRepository(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	public void insert(UUID id, CreateOrderRequest request) {
		jdbc.sql("INSERT INTO orders (id, customer_id, sku, quantity) VALUES (:id, :customerId, :sku, :quantity)")
				.param("id", id)
				.param("customerId", request.customerId())
				.param("sku", request.sku())
				.param("quantity", request.quantity())
				.update();
	}

	public List<Map<String, Object>> findAll() {
		return jdbc.sql("SELECT id, customer_id, sku, quantity, status, created_at FROM orders ORDER BY created_at")
				.query().listOfRows();
	}

	// ---- outbox ----

	// Called inside the same transaction as insert(...), so both rows commit or neither does.
	public void insertOutbox(UUID eventId, String aggregateId, String eventType, String payloadJson) {
		jdbc.sql("INSERT INTO outbox (id, aggregate_id, event_type, payload) "
				+ "VALUES (:id, :aggregateId, :eventType, CAST(:payload AS JSONB))")
				.param("id", eventId)
				.param("aggregateId", aggregateId)
				.param("eventType", eventType)
				.param("payload", payloadJson)
				.update();
	}

	// Oldest first, so events for one order go out in the order they were written.
	public List<OutboxRow> findUnpublished(int limit) {
		return jdbc.sql("SELECT id, aggregate_id, CAST(payload AS TEXT) AS payload FROM outbox "
				+ "WHERE published_at IS NULL ORDER BY created_at LIMIT :limit")
				.param("limit", limit)
				.query((rs, rowNum) -> new OutboxRow(rs.getObject("id", UUID.class), rs.getString("aggregate_id"),
						rs.getString("payload")))
				.list();
	}

	public void markPublished(UUID eventId) {
		jdbc.sql("UPDATE outbox SET published_at = now() WHERE id = :id").param("id", eventId).update();
	}

	// For monitoring: how many events are waiting for Kafka, and how long the oldest one has waited.
	public long countUnpublished() {
		return jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NULL").query(Long.class).single();
	}

	public double oldestUnpublishedAgeSeconds() {
		return jdbc.sql("SELECT CAST(COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0) AS DOUBLE PRECISION) "
				+ "FROM outbox WHERE published_at IS NULL").query(Double.class).single();
	}

	public List<Map<String, Object>> findOutbox() {
		return jdbc.sql("SELECT id, aggregate_id, event_type, created_at, published_at FROM outbox ORDER BY created_at")
				.query().listOfRows();
	}
}
