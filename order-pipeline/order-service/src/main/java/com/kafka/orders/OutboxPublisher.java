package com.kafka.orders;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

// The polling publisher: every second, take unpublished outbox rows (oldest first), send each to Kafka,
// wait for the ack, then mark the row published.
//
// Guarantee: AT-LEAST-ONCE. If the process dies after the Kafka ack but before markPublished, the row is
// still "unpublished" and is sent again on the next run, so consumers MUST tolerate duplicates (step 3).

// Limit: one publisher instance. Two instances would both read the same rows and publish duplicates.

@Component
@ConditionalOnProperty(name = "app.outbox.publisher-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxPublisher {

	private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

	private final OrderRepository repository;
	private final KafkaTemplate<String, Object> kafka;
	private final OrderAvro avro;
	private final ObjectMapper json;
	private final String topic;
	private final int batchSize;
	private final boolean crashAfterSend;

	public OutboxPublisher(OrderRepository repository, KafkaTemplate<String, Object> kafka, OrderAvro avro, ObjectMapper json,
			@Value("${app.topic}") String topic, @Value("${app.outbox.batch-size}") int batchSize,
			@Value("${app.outbox.crash-after-send}") boolean crashAfterSend) {
		this.repository = repository;
		this.kafka = kafka;
		this.avro = avro;
		this.json = json;
		this.topic = topic;
		this.batchSize = batchSize;
		this.crashAfterSend = crashAfterSend;
	}

	@Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms}")
	public void publishPending() {
		for (OutboxRow row : repository.findUnpublished(batchSize)) {
			try {
				// The outbox row id travels as a header: the same id on a re-send lets consumers spot the duplicate.
				// The outbox keeps readable JSON; Avro is produced only now, at publish time.
				// (A row that can never be converted would block the queue here; a real system would park it.)
				var avroValue = avro.toRecord(json.readValue(row.payload(), OrderCreated.class));
				ProducerRecord<String, Object> record = new ProducerRecord<>(topic, row.aggregateId(), avroValue);
				record.headers().add("eventId", row.id().toString().getBytes(StandardCharsets.UTF_8));

				var result = kafka.send(record).get(10, TimeUnit.SECONDS);
				log.info("OUTBOX SENT event {} order {} partition={} offset={}", row.id(), row.aggregateId(),
						result.getRecordMetadata().partition(), result.getRecordMetadata().offset());

				if (crashAfterSend) {
					log.error("CRASHING after the Kafka ack, before marking event {} published", row.id());
					Runtime.getRuntime().halt(1);
				}
				repository.markPublished(row.id());
			}
			catch (Exception e) {
				// Stop at the first failure (do not skip ahead) so per-order ordering is kept; retry next run.
				log.warn("OUTBOX publish failed for event {}, will retry: {}", row.id(), e.toString());
				return;
			}
		}
	}
}
