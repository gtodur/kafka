package com.kafka.producer;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class CarController {

	private static final Logger log = LoggerFactory.getLogger(CarController.class);

	// KafkaTemplate is Spring's sender. Spring Boot builds it from the spring.kafka.* properties.
	private final KafkaTemplate<String, CarEvent> kafkaTemplate;
	private final String topic;
	private final String auditTopic;

	public CarController(KafkaTemplate<String, CarEvent> kafkaTemplate, @Value("${app.topic}") String topic,
			@Value("${app.audit-topic}") String auditTopic) {
		this.kafkaTemplate = kafkaTemplate;
		this.topic = topic;
		this.auditTopic = auditTopic;
		// Setting transaction-id-prefix makes this template transactional, and a transactional template refuses any send()
		// made outside a transaction. Our earlier endpoints send without one, so allow that (it uses a plain producer).
		kafkaTemplate.setAllowNonTransactional(true);
	}

	// 202 Accepted, not 201 Created: send() is asynchronous, so when we reply the broker may not have the message yet.
	@PostMapping("/cars")
	@ResponseStatus(HttpStatus.ACCEPTED)
	// Idempotency-Key (optional HTTP header): the CALLER's name for this one logical event. If the caller retries the same
	// request, it sends the same key again. We pass it on as the Kafka header "eventId" so the consumer can recognise the repeat.
	// No header = we invent a fresh id, so every request counts as a new event.
	public void produce(@RequestBody CarEvent event, @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey) {
		sendAsync(event, idempotencyKey != null ? idempotencyKey : UUID.randomUUID().toString());
	}

	// Sends count cars in a tight loop (without waiting for any ack), so the producer has many records queued at once.
	// Default: ids car-1 ... car-count (spread over partitions). sameKey=true: every record has id car-1 (one partition)
	// and carries its sequence number 1..count in the "year" field, so the order they arrive in is visible.
	@PostMapping("/cars/bulk")
	@ResponseStatus(HttpStatus.ACCEPTED)
	// hotPercent=80: about 80 of every 100 cars get the same id (car-hot), a heavily skewed key, so one partition
	// receives most of the traffic. Used to see a "hot partition".
	// keyed=false sends the messages WITHOUT a key, so the producer spreads them over the partitions by itself.
	public void produceBulk(@RequestParam int count, @RequestParam(defaultValue = "false") boolean sameKey,
			@RequestParam(defaultValue = "0") int hotPercent, @RequestParam(defaultValue = "true") boolean keyed) {
		for (int i = 1; i <= count; i++) {
			String id = sameKey ? "car-1" : (i % 100 < hotPercent ? "car-hot" : "car-" + i);
			sendAsync(new CarEvent(id, "Hyundai", "I30", sameKey ? i : 2018, "PRODUCED"), UUID.randomUUID().toString(), keyed);
		}
	}

	// Which partition does a key land in? The producer computes: murmur2 hash of the key's bytes, made positive,
	// modulo the partition count. Pass several counts (partitions=3,6) to see which keys would move if partitions were added.
	@GetMapping("/cars/partition-for")
	public Map<String, Object> partitionFor(@RequestParam String key, @RequestParam List<Integer> partitions) {
		var byCount = new LinkedHashMap<Integer, Integer>();
		for (int count : partitions) {
			byCount.put(count, Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % count);
		}
		return Map.of("key", key, "partitionByPartitionCount", byCount);
	}

	// A slow, steady stream, so there is time to break something in the middle of it. Sends one car every intervalMs,
	// all with the same id (key, default car-1, so one partition, one leader) and the sequence number 1..count in the "year" field.
	// Runs on its own thread so the HTTP call returns at once. At the end it logs how many sends were acked and how many failed.
	@PostMapping("/cars/stream")
	@ResponseStatus(HttpStatus.ACCEPTED)
	public void produceStream(@RequestParam int count, @RequestParam(defaultValue = "100") long intervalMs,
			@RequestParam(defaultValue = "car-1") String key) {
		new Thread(() -> {
			var futures = new ArrayList<CompletableFuture<?>>();
			for (int i = 1; i <= count; i++) {
				futures.add(sendAsync(new CarEvent(key, "Hyundai", "I30", i, "PRODUCED"), UUID.randomUUID().toString()));
				try {
					Thread.sleep(intervalMs);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					break;
				}
			}
			int acked = 0;
			int failed = 0;
			for (var future : futures) {
				try {
					future.get();
					acked++;
				} catch (Exception e) {
					failed++;
				}
			}
			log.info("STREAM DONE sent={} acked={} failed={}", futures.size(), acked, failed);
		}, "car-stream").start();
	}

	private CompletableFuture<?> sendAsync(CarEvent event, String eventId) {
		return sendAsync(event, eventId, true);
	}

	private CompletableFuture<?> sendAsync(CarEvent event, String eventId, boolean keyed) {
		long start = System.currentTimeMillis();
		// The car id is the key: Kafka hashes the key to pick the partition, so every event for one car lands in the same partition.
		// send() returns immediately with a future. whenComplete runs later, on the producer's background thread,
		// once the broker has answered (result) or the producer has given up (error). That is the only place the outcome is visible.
		// waitedMs = time from send() to the ack: batching wait (linger) + network + broker write.
		// Kafka headers are small key/value pairs that travel next to the message without being part of the JSON payload.
		var record = new ProducerRecord<String, CarEvent>(topic, keyed ? event.id() : null, event);
		record.headers().add("eventId", eventId.getBytes(StandardCharsets.UTF_8));
		return kafkaTemplate.send(record).whenComplete((result, error) -> {
			long waitedMs = System.currentTimeMillis() - start;
			if (error != null) {
				log.error("FAILED {} after {}ms: {}", event.id(), waitedMs, error.toString());
			} else {
				log.info("ACKED {} eventId={} partition={} offset={} waitedMs={}", event.id(), eventId, result.getRecordMetadata().partition(), result.getRecordMetadata().offset(), waitedMs);
			}
		});
	}

	// Same send, but the HTTP thread WAITS for the broker's answer. get() blocks until the future completes:
	// either the ack arrives, or the producer gives up (bounded by delivery.timeout.ms) and get() throws.
	// Only now is 201 Created honest: the broker has confirmed the write per the acks setting.
	@PostMapping("/cars/sync")
	@ResponseStatus(HttpStatus.CREATED)
	public Map<String, Object> produceSync(@RequestBody CarEvent event) throws Exception {
		long start = System.currentTimeMillis();
		var result = kafkaTemplate.send(topic, event.id(), event).get();
		return Map.of(
				"partition", result.getRecordMetadata().partition(),
				"offset", result.getRecordMetadata().offset(),
				"elapsedMs", System.currentTimeMillis() - start);
	}

	// Two writes that must succeed or fail TOGETHER: the event goes to the main topic and a copy to the audit topic.
	// Everything inside executeInTransaction is one Kafka transaction: it is committed when the lambda returns,
	// and aborted if it throws. failBetween=true throws after the first write, to see what "aborted" looks like.
	@PostMapping("/cars/events/atomic")
	@ResponseStatus(HttpStatus.ACCEPTED)
	public void produceAtomic(@RequestBody CarEvent event, @RequestParam(defaultValue = "false") boolean failBetween) {
		kafkaTemplate.executeInTransaction(ops -> {
			ops.send(topic, event.id(), event);
			if (failBetween) {
				throw new IllegalStateException("simulated failure between the two writes");
			}
			ops.send(auditTopic, event.id(), event);
			return true;
		});
	}

	// The same two writes WITHOUT a transaction, for comparison. With failBetween=true the first write has already
	// happened and cannot be taken back: the main topic has the event, the audit topic never gets its copy.
	@PostMapping("/cars/events/plain")
	@ResponseStatus(HttpStatus.ACCEPTED)
	public void producePlain(@RequestBody CarEvent event, @RequestParam(defaultValue = "false") boolean failBetween) throws Exception {
		kafkaTemplate.send(topic, event.id(), event).get();
		if (failBetween) {
			throw new IllegalStateException("simulated failure between the two writes");
		}
		kafkaTemplate.send(auditTopic, event.id(), event).get();
	}
}
