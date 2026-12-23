package com.kafka.notification;

import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

// The replay path for the DLT that @RetryableTopic fills (order.created-dlt). Same idea as in inventory-service:
// it does NOT start by itself. Fix the cause first, then POST /admin/dlt-replay/start; stop it when it has caught up.
@Component
public class DltReplayer {

	public static final String LISTENER_ID = "dlt-replay";

	private static final Logger log = LoggerFactory.getLogger(DltReplayer.class);

	private final KafkaTemplate<String, Object> template;
	private final String mainTopic;

	public DltReplayer(KafkaTemplate<String, Object> retryTemplate, @Value("${app.topic}") String mainTopic) {
		this.template = retryTemplate;
		this.mainTopic = mainTopic;
	}

	// Own group id (separate position from the @DltHandler's group), stopped at startup, raw bytes in and out.
	// The topic name "-dlt" is what @RetryableTopic creates by default (inventory's hand-made one is ".DLT").
	@KafkaListener(id = LISTENER_ID, topics = "${app.topic}-dlt", groupId = "notification-dlt-replay",
			autoStartup = "false",
			properties = {
					"key.deserializer=org.apache.kafka.common.serialization.StringDeserializer",
					"value.deserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer" })
	public void replay(ConsumerRecord<String, byte[]> record) throws Exception {
		if (record.headers().lastHeader("replayed") != null) {
			log.warn("SKIP already-replayed dlt partition={} offset={} key={}", record.partition(), record.offset(),
					record.key());
			return;
		}
		// Always back to the MAIN topic. (For a message that went through the retry topics, the "original topic"
		// header points at the last retry topic, not at order.created, so we do not use it here.)
		var out = new ProducerRecord<String, Object>(mainTopic, null, record.key(), record.value());
		var eventId = record.headers().lastHeader("eventId");
		if (eventId != null) {
			out.headers().add("eventId", eventId.value());
		}
		out.headers().add("replayed", "true".getBytes(StandardCharsets.UTF_8));
		template.send(out).get();
		log.info("REPLAYED dlt partition={} offset={} key={} -> {}", record.partition(), record.offset(), record.key(),
				mainTopic);
	}
}
