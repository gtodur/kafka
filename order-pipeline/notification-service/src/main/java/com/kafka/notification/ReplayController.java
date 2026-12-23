package com.kafka.notification;

import java.util.Map;

import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

// Admin switch for the DLT replay. Replay only AFTER the cause of the failures is fixed.
@RestController
public class ReplayController {

	private final KafkaListenerEndpointRegistry registry;

	public ReplayController(KafkaListenerEndpointRegistry registry) {
		this.registry = registry;
	}

	@PostMapping("/admin/dlt-replay/start")
	public Map<String, Object> start() {
		MessageListenerContainer container = registry.getListenerContainer(DltReplayer.LISTENER_ID);
		container.start();
		return Map.of("running", container.isRunning());
	}

	@PostMapping("/admin/dlt-replay/stop")
	public Map<String, Object> stop() {
		MessageListenerContainer container = registry.getListenerContainer(DltReplayer.LISTENER_ID);
		container.stop();
		return Map.of("running", container.isRunning());
	}
}
