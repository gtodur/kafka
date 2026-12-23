package com.kafka.inventory;

import java.util.List;
import java.util.Map;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class InventoryRepository {

	private final JdbcClient jdbc;

	public InventoryRepository(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	// The dedup step. Returns true if this event id was NEW (row inserted), false if it was already there.
	// ON CONFLICT DO NOTHING lets the primary key decide atomically, even if two consumers race on the same id.
	public boolean markProcessed(String eventId) {
		return jdbc.sql("INSERT INTO processed_event (event_id) VALUES (:id) ON CONFLICT (event_id) DO NOTHING")
				.param("id", eventId).update() == 1;
	}

	// The business effect: take stock if enough is available. Returns false if not (or unknown SKU).
	public boolean takeStock(String sku, int quantity) {
		return jdbc.sql("UPDATE stock SET available = available - :qty WHERE sku = :sku AND available >= :qty")
				.param("qty", quantity).param("sku", sku).update() == 1;
	}

	public void addReservation(String orderId, String sku, int quantity, String status) {
		jdbc.sql("INSERT INTO reservation (order_id, sku, quantity, status) VALUES (:orderId, :sku, :qty, :status)")
				.param("orderId", orderId).param("sku", sku).param("qty", quantity).param("status", status).update();
	}

	public List<Map<String, Object>> stock() {
		return jdbc.sql("SELECT sku, available FROM stock ORDER BY sku").query().listOfRows();
	}

	public List<Map<String, Object>> reservations() {
		return jdbc.sql("SELECT id, order_id, sku, quantity, status, created_at FROM reservation ORDER BY id")
				.query().listOfRows();
	}

	public List<Map<String, Object>> processedEvents() {
		return jdbc.sql("SELECT event_id, processed_at FROM processed_event ORDER BY processed_at")
				.query().listOfRows();
	}
}
