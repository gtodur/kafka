package com.kafka.consumer;

import java.util.Map;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
public class KafkaErrorConfig {

	// The consumer service has no producer settings, so we build the sender used to write to the dead-letter topic (DLT).
	// It has to handle two kinds of value:
	//  - byte[]   : a poison pill. It never became a CarEvent, so the original raw bytes are copied as they were.
	//  - CarEvent : the listener threw after retries. The object is written back out as JSON.
	@Bean
	public KafkaTemplate<String, Object> deadLetterTemplate(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
		var valueSerializer = new DelegatingByTypeSerializer(Map.of(
				byte[].class, new ByteArraySerializer(),
				CarEvent.class, new JacksonJsonSerializer<CarEvent>()));
		var producerFactory = new DefaultKafkaProducerFactory<String, Object>(
				Map.<String, Object>of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers),
				new StringSerializer(), valueSerializer);
		return new KafkaTemplate<>(producerFactory);
	}

	// Decides what happens when the @KafkaListener method throws. Spring Boot picks up this bean automatically.
	// Retry = the container does NOT commit the failed message, seeks back to it, and hands it to the listener again.
	// Backoff = how long to wait between attempts: 1s, then 2s, then 4s. Max 3 retries, so 4 attempts in total.
	// Recoverer = what to do once all attempts have failed. DeadLetterPublishingRecoverer copies the message to
	// "<original topic>.DLT", into the SAME partition number as the original, with headers saying why it failed
	// (exception message, stack trace, original topic/partition/offset). Then the offset moves on, so the
	// partition is unblocked and the bad message is kept for inspection instead of being lost.
	// A deserialization failure is never retried (retrying can't fix bad bytes): it goes straight to the DLT.
	@Bean
	public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> deadLetterTemplate) {
		ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
		backOff.setMaxAttempts(3);
		return new DefaultErrorHandler(new DeadLetterPublishingRecoverer(deadLetterTemplate,
				(record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition())), backOff);
	}
}
