package com.kafka.consumer;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

// Only exists when started with --app.dlt-replay.enabled=true. It reads the dead-letter topic and puts every
// message back on the topic it originally came from, so the normal listener gets another go at it.
@Component
@ConditionalOnProperty(name = "app.dlt-replay.enabled", havingValue = "true")
public class DltReplayer {

	private static final Logger log = LoggerFactory.getLogger(DltReplayer.class);

	private final KafkaTemplate<String, Object> template;

	public DltReplayer(KafkaTemplate<String, Object> deadLetterTemplate) {
		this.template = deadLetterTemplate;
	}

	// Own group id: its saved position is separate from the main listener's, so it replays the DLT once, then waits for more.
	// Per-listener properties: read the value as raw bytes. The global JSON deserializer would try to parse a poison pill
	// ("hello") again, fail again, and push it into yet another dead-letter topic.
	@KafkaListener(topics = "${app.topic}.DLT", groupId = "dlt-replayer",
			properties = {
					"key.deserializer=org.apache.kafka.common.serialization.StringDeserializer",
					"value.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer" })
	public void replay(ConsumerRecord<String, byte[]> record, Acknowledgment ack) throws Exception {
		// A message we already replayed once and that failed again. Replaying it forever would loop, so leave it for a human.
		if (record.headers().lastHeader("replayed") != null) {
			log.warn("SKIP already-replayed dlt partition={} offset={} key={}", record.partition(), record.offset(), record.key());
			ack.acknowledge();
			return;
		}
		// The recoverer stored the original topic in a header when it parked the message.
		String originalTopic = new String(record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC).value(), StandardCharsets.UTF_8);
		// Same key, same bytes. No partition given, so the key decides again (same as the first time).
		var out = new ProducerRecord<String, Object>(originalTopic, null, record.key(), record.value());
		// Keep the event's identity, so the main listener's duplicate check still recognises it after the replay.
		var eventId = record.headers().lastHeader("eventId");
		if (eventId != null) {
			out.headers().add("eventId", eventId.value());
		}
		// Marker header, so a message that fails again and returns to the DLT is recognised above and not replayed in a loop.
		out.headers().add("replayed", "true".getBytes(StandardCharsets.UTF_8));
		// get() waits for the broker's ack. Our offset in the DLT is committed only after this method returns, so we must
		// not return before the copy is safely written, otherwise a failed send would silently lose the message.
		template.send(out).get();
		// Manual ack mode applies to every listener: without this call this offset would never be saved.
		ack.acknowledge();
		log.info("REPLAYED dlt partition={} offset={} key={} -> {}", record.partition(), record.offset(), record.key(), originalTopic);
	}
}
