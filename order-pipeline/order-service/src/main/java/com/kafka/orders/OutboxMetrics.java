package com.kafka.orders;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

// The two numbers that say whether the outbox is healthy. A gauge asks the database each time the metric is read
// (cheap: the partial index only holds unpublished rows).
//  - outbox.unpublished.count        : rows waiting for Kafka. A little is normal; steady growth is not.
//  - outbox.oldest.unpublished.age   : how long the oldest row has waited. THE alert: "events are stuck".
@Component
public class OutboxMetrics {

	public OutboxMetrics(MeterRegistry registry, OrderRepository repository) {
		Gauge.builder("outbox.unpublished.count", repository, OrderRepository::countUnpublished)
				.description("Outbox rows not yet confirmed by Kafka").register(registry);
		Gauge.builder("outbox.oldest.unpublished.age", repository, OrderRepository::oldestUnpublishedAgeSeconds)
				.baseUnit("seconds").description("Age of the oldest unpublished outbox row").register(registry);
	}
}
