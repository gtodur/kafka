package com.kafka.orders;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

// STEP 1 (kept for comparison): the NAIVE version. Two separate systems (Postgres and Kafka) are written one after the other,
// and nothing makes the two writes succeed or fail together. That is the "dual write" problem.
// Both methods below are deliberately broken in one place, selected by the "fail" flag.
@Service
public class OrderService {

	private static final Logger log = LoggerFactory.getLogger(OrderService.class);

	private final OrderRepository repository;
	private final TransactionTemplate transaction;
	private final KafkaTemplate<String, Object> kafka;
	private final OrderAvro avro;
	private final ObjectMapper json;
	private final String topic;

	public OrderService(OrderRepository repository, TransactionTemplate transaction,
			KafkaTemplate<String, Object> kafka, OrderAvro avro, ObjectMapper json, @Value("${app.topic}") String topic) {
		this.repository = repository;
		this.transaction = transaction;
		this.kafka = kafka;
		this.avro = avro;
		this.json = json;
		this.topic = topic;
	}

	// STEP 2: the fix. ONE database transaction writes the order AND an outbox row, so they commit or roll back
	// together. Nothing talks to Kafka here; the OutboxPublisher sends the outbox row afterwards.
	// fail=true throws inside the transaction: both rows roll back, so there is no order and no event.
	public UUID createWithOutbox(CreateOrderRequest request, boolean fail) {
		UUID id = UUID.randomUUID();
		OrderCreated event = new OrderCreated(id.toString(), request.customerId(), request.sku(), request.quantity(),
				request.currency());
		String payload = json.writeValueAsString(event);

		transaction.executeWithoutResult(status -> {
			repository.insert(id, request);
			repository.insertOutbox(UUID.randomUUID(), id.toString(), "OrderCreated", payload);
			if (fail) {
				throw new IllegalStateException("simulated failure inside the transaction (order " + id
						+ ": neither the order row nor the outbox row is saved)");
			}
		});
		log.info("DB COMMITTED order {} together with its outbox row", id);
		return id;
	}

	// Order A: write the database first, then publish.
	// fail=true simulates "the process dies, or Kafka is unreachable, right after the DB commit".
	// Result: the order exists in Postgres, but no event was ever published.
	public UUID createDbFirst(CreateOrderRequest request, boolean fail) {
		UUID id = UUID.randomUUID();

		transaction.executeWithoutResult(status -> repository.insert(id, request));
		log.info("DB COMMITTED order {}", id);

		if (fail) {
			throw new IllegalStateException("simulated failure after the DB commit, before the Kafka send (order "
					+ id + " is in the database, no event was published)");
		}
		publish(id, request);
		return id;
	}

	// Order B: publish first, then write the database.
	// fail=true simulates "the database insert fails after the event is already out".
	// Result: the event is in Kafka (consumers will react to it), but the order row was rolled back.
	public UUID createKafkaFirst(CreateOrderRequest request, boolean fail) {
		UUID id = UUID.randomUUID();

		publish(id, request);

		transaction.executeWithoutResult(status -> {
			repository.insert(id, request);
			if (fail) {
				// Throwing inside the transaction makes Spring roll the insert back.
				throw new IllegalStateException("simulated failure during the DB transaction (order " + id
						+ " was published to Kafka, but its row is rolled back)");
			}
		});
		log.info("DB COMMITTED order {}", id);
		return id;
	}

	// Waits for the broker's ack, so a Kafka problem becomes an exception here instead of a silent log line.
	private void publish(UUID id, CreateOrderRequest request) {
		OrderCreated event = new OrderCreated(id.toString(), request.customerId(), request.sku(), request.quantity(),
				request.currency());
		try {
			var result = kafka.send(topic, event.orderId(), avro.toRecord(event)).get(10, TimeUnit.SECONDS);
			log.info("KAFKA ACKED order {} partition={} offset={}", id, result.getRecordMetadata().partition(),
					result.getRecordMetadata().offset());
		}
		catch (Exception e) {
			throw new IllegalStateException("Kafka publish failed for order " + id + ": " + e.getMessage(), e);
		}
	}
}
