package com.kafka.notification;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class OrderEventListener {

	private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

	private final NotificationRepository repository;
	private final TransactionTemplate transaction;
	private final boolean simulateFailures;
	// Counts attempts per order, only to simulate a failure that goes away by itself (customer "flaky").
	private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();

	public OrderEventListener(NotificationRepository repository, TransactionTemplate transaction,
			@Value("${app.simulate-failures}") boolean simulateFailures) {
		this.repository = repository;
		this.transaction = transaction;
		this.simulateFailures = simulateFailures;
	}

	// Same pattern as inventory-service: dedup row + effect in one DB transaction.
	// WHERE THIS STOPS: the "e-mail" below is just a log line, which is OUTSIDE the transaction. A real e-mail or
	// HTTP call sent inside the transaction can still go out twice if the process dies after sending and before the
	// commit. For those, pass the eventId to the provider as an idempotency key, or accept an occasional duplicate.
	//
	// STEP 4, style 2: NON-BLOCKING retries. A failed message is moved to a retry topic and the main topic carries on,
	// so one bad message never stalls the partition. Spring creates the topics (order.created-retry-..., ...-dlt).
	// kafkaTemplate = the sender that writes to the retry topics and the DLT (see RetryTemplateConfig).
	// Trade-off: messages for the same key can now be handled OUT OF ORDER. Fine for e-mails, wrong for stock levels.
	// 4 attempts in total: the first delivery plus 3 retries after 1s, 2s and 4s. Then the message goes to the DLT.
	@RetryableTopic(attempts = "4", backOff = @BackOff(delay = 1000, multiplier = 2.0), numPartitions = "6",
			replicationFactor = "3", kafkaTemplate = "retryTemplate")
	@KafkaListener(topics = "${app.topic}")
	public void onOrderCreated(ConsumerRecord<String, GenericRecord> record) {
		OrderCreated order = OrderCreated.from(record.value());
		String eventId = eventId(record);

		transaction.executeWithoutResult(status -> {
			if (!repository.markProcessed(eventId)) {
				log.info("DUPLICATE ignored: event {} (order {})", eventId, order.orderId());
				return;
			}
			String message = "Thanks " + order.customerId() + ", we received your order of " + order.quantity() + " x "
					+ order.sku() + " (" + order.currency() + ")";
			repository.add(order.orderId(), order.customerId(), message);

			// Simulated e-mail provider trouble, thrown after the row was added so the rollback is visible.
			// "flaky" fails on its first 2 attempts, then works. "always-fail" never works (ends in the DLT).
			int attempt = attempts.computeIfAbsent(order.orderId(), k -> new AtomicInteger()).incrementAndGet();
			if (simulateFailures && ("always-fail".equals(order.customerId()) || ("flaky".equals(order.customerId()) && attempt <= 2))) {
				throw new IllegalStateException("e-mail provider unavailable (attempt " + attempt + ")");
			}
			log.info("E-MAIL (simulated) partition={} to {}: {}", record.partition(), order.customerId(), message);
		});
	}

	// Receives what @RetryableTopic gives up on, after all attempts. A real service would alert, store or park it.
	@DltHandler
	public void gaveUp(ConsumerRecord<String, GenericRecord> record) {
		log.error("GAVE UP on order {} (topic {}): needs a human", record.key(), record.topic());
	}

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
