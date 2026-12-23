package com.kafka.inventory;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

// The replay path: reads the dead-letter topic and puts each message back on the topic it came from, so the normal
// listener gets another go. It does NOT start by itself: POST /admin/dlt-replay/start (after the cause is fixed),
// POST /admin/dlt-replay/stop when it has caught up. See ReplayController.
@Component
public class DltReplayer {

	public static final String LISTENER_ID = "dlt-replay";

	private static final Logger log = LoggerFactory.getLogger(DltReplayer.class);

	private final KafkaTemplate<String, Object> template;

	public DltReplayer(KafkaTemplate<String, Object> deadLetterTemplate) {
		this.template = deadLetterTemplate;
	}

	// autoStartup=false: stays stopped until the endpoint starts it.
	// Own group id: its saved position is separate from the main listener's.
	// Per-listener properties read the value as raw bytes: the global JSON deserializer would choke on a poison pill
	// again and send it to yet another dead-letter topic.
	@KafkaListener(id = LISTENER_ID, topics = "${app.topic}.DLT", groupId = "inventory-dlt-replay", autoStartup = "false",
			properties = {
					"key.deserializer=org.apache.kafka.common.serialization.StringDeserializer",
					"value.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer" })
	public void replay(ConsumerRecord<String, byte[]> record) throws Exception {
		// Already replayed once and it failed again: replaying forever would loop, so leave it for a human.
		if (record.headers().lastHeader("replayed") != null) {
			log.warn("SKIP already-replayed dlt partition={} offset={} key={}", record.partition(), record.offset(),
					record.key());
			return;
		}
		// The recoverer stored the original topic in a header when it parked the message.
		String originalTopic = new String(record.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC).value(),
				StandardCharsets.UTF_8);
		// Same key, same bytes, no partition given: the key decides the partition again.
		var out = new ProducerRecord<String, Object>(originalTopic, null, record.key(), record.value());
		// Keep the event's identity so the dedup table in OrderEventListener still recognises it.
		var eventId = record.headers().lastHeader("eventId");
		if (eventId != null) {
			out.headers().add("eventId", eventId.value());
		}
		out.headers().add("replayed", "true".getBytes(StandardCharsets.UTF_8));
		// Wait for the broker's ack before returning: our DLT offset is committed after this method returns.
		template.send(out).get();
		log.info("REPLAYED dlt partition={} offset={} key={} -> {}", record.partition(), record.offset(), record.key(),
				originalTopic);
	}
}
