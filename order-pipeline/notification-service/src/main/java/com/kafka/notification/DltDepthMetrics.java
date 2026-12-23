package com.kafka.notification;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

// dlt.depth = how many dead letters are currently retained in this service's dead-letter topic
// (sum over partitions of end offset minus start offset), refreshed every 15 seconds.
// Alert on it GROWING (new failures). Caveat: replaying does not delete dead letters, so after a replay the number
// stays up until retention removes them. Treat the rate of increase as the signal, not the absolute value.
@Component
public class DltDepthMetrics {

	private static final Logger log = LoggerFactory.getLogger(DltDepthMetrics.class);

	private final AtomicLong depth = new AtomicLong();
	private final Admin admin;
	private final String topic;
	private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
		Thread thread = new Thread(r, "dlt-depth");
		thread.setDaemon(true);
		return thread;
	});

	public DltDepthMetrics(MeterRegistry registry, @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
			@Value("${app.topic}") String mainTopic) {
		this.topic = mainTopic + "-dlt";
		this.admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
		Gauge.builder("dlt.depth", depth, AtomicLong::get).tag("topic", topic)
				.description("Dead letters currently retained in the DLT").register(registry);
		scheduler.scheduleWithFixedDelay(this::refresh, 0, 15, TimeUnit.SECONDS);
	}

	private void refresh() {
		try {
			var description = admin.describeTopics(List.of(topic)).allTopicNames().get(10, TimeUnit.SECONDS).get(topic);
			Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
			Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
			description.partitions().forEach(p -> {
				TopicPartition tp = new TopicPartition(topic, p.partition());
				latest.put(tp, OffsetSpec.latest());
				earliest.put(tp, OffsetSpec.earliest());
			});
			var end = admin.listOffsets(latest).all().get(10, TimeUnit.SECONDS);
			var begin = admin.listOffsets(earliest).all().get(10, TimeUnit.SECONDS);
			long total = 0;
			for (TopicPartition tp : end.keySet()) {
				total += end.get(tp).offset() - begin.get(tp).offset();
			}
			depth.set(total);
		}
		catch (Exception e) {
			// Usually: the DLT topic does not exist yet. The gauge simply stays at its last value.
			log.debug("Could not read the depth of {}: {}", topic, e.toString());
		}
	}

	@PreDestroy
	void close() {
		scheduler.shutdownNow();
		admin.close();
	}
}
