package com.kafka.notification;

import java.util.List;
import java.util.Map;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class NotificationRepository {

	private final JdbcClient jdbc;

	public NotificationRepository(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	// true = new event id, false = already handled (see inventory-service for the same pattern).
	public boolean markProcessed(String eventId) {
		return jdbc.sql("INSERT INTO processed_event (event_id) VALUES (:id) ON CONFLICT (event_id) DO NOTHING")
				.param("id", eventId).update() == 1;
	}

	public void add(String orderId, String customerId, String message) {
		jdbc.sql("INSERT INTO notification (order_id, customer_id, message) VALUES (:orderId, :customerId, :message)")
				.param("orderId", orderId).param("customerId", customerId).param("message", message).update();
	}

	public List<Map<String, Object>> all() {
		return jdbc.sql("SELECT id, order_id, customer_id, message, created_at FROM notification ORDER BY id")
				.query().listOfRows();
	}
}
