package com.kafka.eos;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

// Consume -> transform -> produce: read a car from the input topic, write a "processed" copy to the output topic.
// Whether the read, the write and the offset commit happen atomically depends on the profile: see application-eos.properties.
@Component
public class TransformListener {

	private static final Logger log = LoggerFactory.getLogger(TransformListener.class);

	private final KafkaTemplate<String, CarEvent> template;
	private final String outputTopic;
	private final boolean crashEnabled;

	public TransformListener(KafkaTemplate<String, CarEvent> template,
			@Value("${app.output-topic}") String outputTopic,
			@Value("${app.crash-enabled}") boolean crashEnabled) {
		this.template = template;
		this.outputTopic = outputTopic;
		this.crashEnabled = crashEnabled;
	}

	@KafkaListener(topics = "${app.input-topic}")
	public void transform(ConsumerRecord<String, CarEvent> record) throws Exception {
		CarEvent in = record.value();
		log.info("IN   partition={} offset={} key={} value={}", record.partition(), record.offset(), record.key(), in);

		// Something that lives OUTSIDE Kafka (an e-mail, an HTTP call, a database row). A Kafka transaction cannot undo it,
		// so if this message is processed twice, this line appears twice even when the output topic stays clean.
		log.info("SIDE EFFECT (outside Kafka): would send an e-mail about {}", in.id());

		// The transformation: shout the make and mark the event as processed.
		CarEvent out = new CarEvent(in.id(), in.make().toUpperCase(), in.model(), in.year(), "PROCESSED");

		// get() waits until the broker has the record, so that the crash below really happens AFTER the write.
		// In a transaction the record is on the broker but invisible to read_committed readers until the commit.
		template.send(outputTopic, record.key(), out).get();
		log.info("SENT to {}: {}", outputTopic, out);

		// CRASH: the process dies after the output was written but before the offset commit (and, in a transaction, before its commit).
		// halt() ends the JVM at once, like a power cut: no shutdown hooks, no clean close.
		if ("CRASH".equals(in.eventType()) && crashEnabled) {
			log.error("CRASHING after the write, before the commit: partition={} offset={}", record.partition(), record.offset());
			Runtime.getRuntime().halt(1);
		}
		// FAIL: an exception after the write. In a transaction this aborts it; without one, the written record stays.
		if ("FAIL".equals(in.eventType())) {
			throw new IllegalStateException("simulated failure after the write for " + in.id());
		}
	}
}
