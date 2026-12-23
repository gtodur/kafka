package com.kafka.inventory;

import java.util.Map;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.generic.GenericRecord;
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
import org.springframework.util.backoff.ExponentialBackOff;

// STEP 4, style 1: BLOCKING retries. The container holds the failed message, waits, and tries it again on the same
// partition. Order is kept, but nothing behind it on that partition moves until it succeeds or is parked in the DLT.
@Configuration
public class KafkaErrorConfig {

	// This service has no producer settings, so we build the sender used to write to the dead-letter topic (DLT).
	// It must handle two kinds of value:
	//  - byte[]       : a poison pill. It never became an OrderCreated, so the original raw bytes are copied as they were.
	//  - GenericRecord : the listener threw after all retries. The Avro record is written back out through the registry.
	@Bean
	public KafkaTemplate<String, Object> deadLetterTemplate(
			@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
			@Value("${app.schema-registry-url}") String registryUrl) {
		var avro = new KafkaAvroSerializer();
		avro.configure(Map.of("schema.registry.url", registryUrl), false);
		// "true" = match by assignable type: the value is a GenericData.Record, which is a GenericRecord.
		var valueSerializer = new DelegatingByTypeSerializer(Map.of(
				byte[].class, new ByteArraySerializer(),
				GenericRecord.class, avro), true);
		var producerFactory = new DefaultKafkaProducerFactory<String, Object>(
				Map.<String, Object>of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers),
				new StringSerializer(), valueSerializer);
		return new KafkaTemplate<>(producerFactory);
	}

	// What happens when the listener throws. Spring Boot attaches this bean to the listener container.
	// Backoff: wait 1s, 2s, 4s between attempts, 3 retries, so 4 attempts in total. After that the recoverer copies
	// the message to "<topic>.DLT" (same partition number) with headers saying why, and the offset moves on.
	// Not retried at all: a deserialization failure (bad bytes can't fix themselves) and IllegalArgumentException,
	// which we use for "this data is invalid" (retrying the same data gives the same error). Both go straight to the DLT.
	// The retries run inside the consumer's poll loop, so total backoff must stay well below max.poll.interval.ms (5 min).
	@Bean
	public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> deadLetterTemplate) {
		ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
		backOff.setMaxAttempts(3);
		DefaultErrorHandler handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(deadLetterTemplate,
				(record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition())), backOff);
		handler.addNotRetryableExceptions(IllegalArgumentException.class);
		return handler;
	}
}
