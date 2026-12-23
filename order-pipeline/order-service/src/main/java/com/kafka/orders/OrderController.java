package com.kafka.orders;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OrderController {

	private final OrderService service;
	private final OrderRepository repository;

	public OrderController(OrderService service, OrderRepository repository) {
		this.service = service;
		this.repository = repository;
	}

	// STEP 2: the outbox version. The request returns as soon as the DB transaction commits, even if Kafka is down.
	// ?fail=true breaks it inside the transaction, to show that both rows roll back together.
	@PostMapping("/orders")
	@ResponseStatus(HttpStatus.CREATED)
	public Map<String, Object> create(@RequestBody CreateOrderRequest request,
			@RequestParam(defaultValue = "false") boolean fail) {
		UUID id = service.createWithOutbox(request, fail);
		return Map.of("orderId", id);
	}

	// Load generator for the concurrency experiments: creates `count` outbox orders for SKU-RED-1, quantity 1.
	// Each order gets its own random id, so the Kafka key (the order id) spreads them over all partitions.
	@PostMapping("/orders/bulk")
	@ResponseStatus(HttpStatus.CREATED)
	public Map<String, Object> bulk(@RequestParam(defaultValue = "12") int count,
			@RequestParam(defaultValue = "bulk-customer") String customerId) {
		for (int i = 0; i < count; i++) {
			service.createWithOutbox(new CreateOrderRequest(customerId, "SKU-RED-1", 1, null), false);
		}
		return Map.of("created", count);
	}

	// DB first, then Kafka. (step 1, kept for comparison) ?fail=true breaks it between the two writes.
	@PostMapping("/orders/db-first")
	@ResponseStatus(HttpStatus.CREATED)
	public Map<String, Object> dbFirst(@RequestBody CreateOrderRequest request,
			@RequestParam(defaultValue = "false") boolean fail) {
		UUID id = service.createDbFirst(request, fail);
		return Map.of("orderId", id);
	}

	// Kafka first, then DB. ?fail=true breaks the DB write after the event is out.
	@PostMapping("/orders/kafka-first")
	@ResponseStatus(HttpStatus.CREATED)
	public Map<String, Object> kafkaFirst(@RequestBody CreateOrderRequest request,
			@RequestParam(defaultValue = "false") boolean fail) {
		UUID id = service.createKafkaFirst(request, fail);
		return Map.of("orderId", id);
	}

	// The outbox table: published_at is empty until Kafka has acknowledged the event.
	@GetMapping("/outbox")
	public List<Map<String, Object>> outbox() {
		return repository.findOutbox();
	}

	// What is really in the database (compare it with the messages in Kafbat).
	@GetMapping("/orders")
	public List<Map<String, Object>> orders() {
		return repository.findAll();
	}
}
