package com.kafka.consumer;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class CarListener {

	private static final Logger log = LoggerFactory.getLogger(CarListener.class);

	private final long processingDelayMs;
	private final boolean simulateBug;
	private final boolean crashEnabled;
	private final boolean ackFirst;
	private final OrderTracker orderTracker;

	// Counts how many times each message (partition-offset) has been handed to us, so we can log "attempt=N"
	// and make FLAKY messages succeed on a later attempt. Grows forever: fine for a learning toy, not for production.
	private final Map<String, Integer> attempts = new ConcurrentHashMap<>();

	// The ids of events we have FINISHED. Kept in memory only, so it is forgotten when the process stops. That is the
	// weakness this step is meant to expose; a durable version (a database table) comes later in the roadmap.
	private final Set<String> processedEventIds = ConcurrentHashMap.newKeySet();

	public CarListener(@Value("${app.processing-delay-ms}") long processingDelayMs,
			@Value("${app.simulate-bug}") boolean simulateBug,
			@Value("${app.crash-enabled}") boolean crashEnabled,
			@Value("${app.ack-first}") boolean ackFirst,
			OrderTracker orderTracker) {
		this.processingDelayMs = processingDelayMs;
		this.simulateBug = simulateBug;
		this.crashEnabled = crashEnabled;
		this.ackFirst = ackFirst;
		this.orderTracker = orderTracker;
	}

	// Spring starts a background thread that polls the broker and calls this method once per message.
	// ConsumerRecord (instead of just CarEvent) also gives us where the message came from: partition and offset.
	@KafkaListener(topics = "${app.topic}")
	public void onCar(ConsumerRecord<String, CarEvent> record, Acknowledgment ack) throws InterruptedException {
		// The producer put a unique id for the logical event in the "eventId" header. No header = nothing to dedup on.
		var header = record.headers().lastHeader("eventId");
		String eventId = header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
		// Idempotent consumer: if we already finished this event, do not do the work again, but still ack so the
		// offset moves on. Checked BEFORE the work, but the id is only recorded AFTER it succeeds (see below).
		if (eventId != null && processedEventIds.contains(eventId)) {
			log.warn("DUPLICATE skipped partition={} offset={} eventId={}", record.partition(), record.offset(), eventId);
			ack.acknowledge();
			return;
		}
		// Lab B: counts per partition and ordering checks. Does nothing unless --app.order-check=true.
		orderTracker.track(record);
		int attempt = attempts.merge(record.partition() + "-" + record.offset(), 1, Integer::sum);
		log.info("START partition={} offset={} attempt={} eventId={} key={} value={}", record.partition(), record.offset(), attempt, eventId, record.key(), record.value());
		CarEvent car = record.value();
		// ackFirst=true is the AT-MOST-ONCE style: commit the offset BEFORE doing the work. If we die after this line,
		// the message is never redelivered, and the work it needed is lost. (Default false = AT-LEAST-ONCE: ack after the work.)
		if (ackFirst) {
			ack.acknowledge();
			log.info("ACKED (before work) partition={} offset={}", record.partition(), record.offset());
		}
		// CRASH_EARLY = the process dies BEFORE any work was done. Where the offset stands at that moment decides the outcome.
		if ("CRASH_EARLY".equals(car.eventType()) && crashEnabled) {
			log.error("CRASHING before work: partition={} offset={}", record.partition(), record.offset());
			Runtime.getRuntime().halt(1);
		}
		// Pretend the real work (DB write, HTTP call...) takes a while. With manual acks the offset is committed only when we call ack.acknowledge() below.
		Thread.sleep(processingDelayMs);
		// Fake failures, chosen by the eventType in the payload:
		// FAIL = throws while app.simulate-bug=true (a bug in our code; "deploying the fix" = restarting with it false). FLAKY = throws on attempts 1 and 2, works on 3 (a temporary glitch).
		if (("FAIL".equals(car.eventType()) && simulateBug) || ("FLAKY".equals(car.eventType()) && attempt <= 2)) {
			throw new IllegalStateException("simulated failure for " + car.id() + " on attempt " + attempt);
		}
		log.info("DONE  partition={} offset={}", record.partition(), record.offset());
		// CRASH = the process dies RIGHT HERE: the work above is finished (imagine the DB row is written) but the
		// commit below has not happened yet. halt() kills the JVM instantly: no shutdown hooks, no clean consumer close,
		// like a power cut or kill -9. Restart with --app.crash-enabled=false, or it will crash again on the same message.
		if ("CRASH".equals(car.eventType()) && crashEnabled) {
			log.error("CRASHING before ack: partition={} offset={}", record.partition(), record.offset());
			Runtime.getRuntime().halt(1);
		}
		// Remember the event as done. Recorded only after the work succeeded: if we recorded it first and the work then
		// threw, the retry would be wrongly skipped as a "duplicate" and the work would never happen.
		// The gap between the work above and this line is the same crash window as before: dying here still allows a duplicate.
		if (eventId != null) {
			processedEventIds.add(eventId);
		}
		// The commit point: "I have finished this message, move my saved position past it." (Skipped if we already acked first.)
		if (!ackFirst) {
			ack.acknowledge();
			log.info("ACKED partition={} offset={}", record.partition(), record.offset());
		}
	}
}
