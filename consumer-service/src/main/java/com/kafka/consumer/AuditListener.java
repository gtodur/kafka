package com.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

// Reads the audit copies, only to show them in the log. Used to compare what each consumer sees from the two topics.
@Component
public class AuditListener {

	private static final Logger log = LoggerFactory.getLogger(AuditListener.class);

	@KafkaListener(topics = "${app.audit-topic}")
	public void onAudit(ConsumerRecord<String, CarEvent> record, Acknowledgment ack) {
		log.info("AUDIT partition={} offset={} key={} value={}", record.partition(), record.offset(), record.key(), record.value());
		// Manual ack mode applies to every listener in this app.
		ack.acknowledge();
	}
}
