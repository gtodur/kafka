package com.kafka.inventory;

import java.util.List;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

// Read-only views, to check the results with HTTP requests.
@RestController
public class InventoryController {

	private final InventoryRepository repository;

	public InventoryController(InventoryRepository repository) {
		this.repository = repository;
	}

	@GetMapping("/stock")
	public List<Map<String, Object>> stock() {
		return repository.stock();
	}

	@GetMapping("/reservations")
	public List<Map<String, Object>> reservations() {
		return repository.reservations();
	}

	@GetMapping("/processed-events")
	public List<Map<String, Object>> processedEvents() {
		return repository.processedEvents();
	}
}
