package com.kafka.notification;

import java.util.Map;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;

@Configuration
public class RetryTemplateConfig {

	// The sender used by @RetryableTopic (to write to the retry topics and the DLT) and by the DltReplayer.
	// It must handle two kinds of value:
	//  - GenericRecord : a message that failed in the listener. It is written back out as Avro through the registry.
	//  - byte[]       : a poison pill. It never became an OrderCreated, so the original raw bytes are copied unchanged.
	// A single Avro serializer would try to treat the raw bytes as a record and fail, so we pick by type.
	@Bean
	public KafkaTemplate<String, Object> retryTemplate(
			@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
			@Value("${app.schema-registry-url}") String registryUrl) {
		var avro = new KafkaAvroSerializer();
		avro.configure(Map.of("schema.registry.url", registryUrl), false);
		// "true" = match by assignable type: the value is a GenericData.Record, which is a GenericRecord.
		var valueSerializer = new DelegatingByTypeSerializer(Map.of(
				byte[].class, new ByteArraySerializer(),
				GenericRecord.class, avro), true);
		var producerFactory = new DefaultKafkaProducerFactory<String, Object>(
				Map.<String, Object>of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
						ProducerConfig.ACKS_CONFIG, "all"),
				new StringSerializer(), valueSerializer);
		return new KafkaTemplate<>(producerFactory);
	}
}
