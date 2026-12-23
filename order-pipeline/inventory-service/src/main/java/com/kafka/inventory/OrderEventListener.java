package com.kafka.inventory;

import java.nio.charset.StandardCharsets;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class OrderEventListener {

	private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

	private final InventoryRepository repository;
	private final TransactionTemplate transaction;
	private final boolean dedupEnabled;
	private final boolean crashBeforeCommit;
	private final boolean crashAfterCommit;
	private final boolean simulateBug;
	private final long processingDelayMs;

	public OrderEventListener(InventoryRepository repository, TransactionTemplate transaction,
			@Value("${app.dedup-enabled}") boolean dedupEnabled,
			@Value("${app.crash-before-commit}") boolean crashBeforeCommit,
			@Value("${app.crash-after-commit:false}") boolean crashAfterCommit,
			@Value("${app.simulate-bug}") boolean simulateBug,
			@Value("${app.processing-delay-ms}") long processingDelayMs) {
		this.repository = repository;
		this.transaction = transaction;
		this.dedupEnabled = dedupEnabled;
		this.crashBeforeCommit = crashBeforeCommit;
		this.crashAfterCommit = crashAfterCommit;
		this.simulateBug = simulateBug;
		this.processingDelayMs = processingDelayMs;
	}

	// Kafka delivers AT LEAST ONCE (the offset is committed after this method returns), so the same event can arrive
	// twice. The trick: the dedup row and the business effect are written in ONE database transaction, so either
	// both exist (done) or neither does (a retry starts clean). Never "dedup first, effect later" in separate commits.
	@KafkaListener(topics = "${app.topic}")
	public void onOrderCreated(ConsumerRecord<String, GenericRecord> record) {
		OrderCreated order = OrderCreated.from(record.value());
		String eventId = eventId(record);

		// Experiment switch: pretend each order takes a while, so consumer lag becomes visible.
		if (processingDelayMs > 0) {
			try {
				Thread.sleep(processingDelayMs);
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}

		// Invalid data: retrying the same data can never help, so this is NOT retried (see KafkaErrorConfig): straight to the DLT.
		if (order.quantity() <= 0) {
			throw new IllegalArgumentException("invalid quantity " + order.quantity() + " for order " + order.orderId());
		}

		transaction.executeWithoutResult(status -> {
			if (dedupEnabled && !repository.markProcessed(eventId)) {
				log.info("DUPLICATE ignored: event {} (order {}) was already processed", eventId, order.orderId());
				return;
			}

			boolean taken = repository.takeStock(order.sku(), order.quantity());
			repository.addReservation(order.orderId(), order.sku(), order.quantity(), taken ? "RESERVED" : "REJECTED");
			// Simulated bug, thrown AFTER the stock change: the exception rolls the whole transaction back (the stock
			// change and the dedup row), so a retry or a later replay starts from a clean state.
			if (simulateBug && order.quantity() > 50) {
				throw new IllegalStateException("simulated bug while reserving " + order.quantity() + " x " + order.sku());
			}

			log.info("PROCESSED partition={} event {} order {} sku={} qty={} -> {}", record.partition(), eventId,
					order.orderId(), order.sku(), order.quantity(), taken ? "RESERVED" : "REJECTED");

			if (crashBeforeCommit) {
				log.error("CRASHING inside the transaction, before the commit (event {})", eventId);
				Runtime.getRuntime().halt(1);
			}
		});

		// Experiment switch: the DB transaction above is COMMITTED, but Kafka's offset is not (that happens after this
		// method returns). Dying here is the classic "processed but crashed before commit": on restart the broker
		// redelivers this record (and the rest of the polled batch), which is exactly what dedup must absorb.
		if (crashAfterCommit) {
			log.error("CRASHING after the DB commit, before the offset commit (event {})", eventId);
			Runtime.getRuntime().halt(1);
		}
	}

	// The outbox publisher sends the outbox row id as the "eventId" header. Events from the step 1 naive endpoints
	// have no such header; for those we fall back to an id derived from the order id (and warn).
	private String eventId(ConsumerRecord<String, GenericRecord> record) {
		Header header = record.headers().lastHeader("eventId");
		if (header == null) {
			log.warn("No eventId header at partition={} offset={}; using order id as the event id", record.partition(),
					record.offset());
			return "order:" + record.value().get("orderId");
		}
		return new String(header.value(), StandardCharsets.UTF_8);
	}
}
