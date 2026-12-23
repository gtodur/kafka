package com.kafka.consumer;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

// Lab B measuring tool, switched on with --app.order-check=true. It only watches and logs; it never changes processing.
// It reports three things:
//  - TALLY       : how many messages each partition delivered (shows an even spread or a hot partition)
//  - KEY MOVED   : the same key arrived from a different partition than before (partitions were added)
//  - OUT OF ORDER: for one key, a lower sequence number arrived after a higher one. The sequence is the "year" field,
//                  which the producer's /cars/stream endpoint fills with 1, 2, 3 ...
// State is in memory, so use a fresh topic and consumer group for each run, or numbers from earlier runs will confuse it.
@Component
public class OrderTracker {

	private static final Logger log = LoggerFactory.getLogger(OrderTracker.class);

	private final boolean enabled;
	private final Map<String, Integer> highestSeqByKey = new ConcurrentHashMap<>();
	private final Map<String, Integer> lastPartitionByKey = new ConcurrentHashMap<>();
	private final Map<Integer, LongAdder> countByPartition = new ConcurrentHashMap<>();
	private final LongAdder total = new LongAdder();

	public OrderTracker(@Value("${app.order-check}") boolean enabled) {
		this.enabled = enabled;
	}

	public void track(ConsumerRecord<String, CarEvent> record) {
		if (!enabled) {
			return;
		}
		countByPartition.computeIfAbsent(record.partition(), p -> new LongAdder()).increment();
		total.increment();
		if (total.sum() % 500 == 0) {
			log.info("TALLY after {} messages, per partition: {}", total.sum(), new TreeMap<>(countByPartition));
		}
		// A message sent without a key has nothing to check ordering against.
		String key = record.key();
		if (key == null) {
			return;
		}
		int seq = record.value().year();
		int[] previousHighest = { Integer.MIN_VALUE };
		highestSeqByKey.compute(key, (k, old) -> {
			previousHighest[0] = old == null ? Integer.MIN_VALUE : old;
			return Math.max(previousHighest[0], seq);
		});
		if (seq < previousHighest[0]) {
			log.warn("OUT OF ORDER key={} seq={} arrived after seq={} (partition={} offset={})",
					key, seq, previousHighest[0], record.partition(), record.offset());
		}
		Integer previousPartition = lastPartitionByKey.put(key, record.partition());
		if (previousPartition != null && previousPartition != record.partition()) {
			log.warn("KEY MOVED key={} was on partition {}, now arriving from partition {}", key, previousPartition, record.partition());
		}
	}
}
