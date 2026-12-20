package com.example.fanout.websocket.web;

import com.example.fanout.common.UpdateMessage;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Simulated push endpoint.
 *
 * <p>The active socket master calls this endpoint for every WebSocket service
 * that has at least one user interested in the project of an update. Every call
 * is counted in {@code messages_received_total} tagged with the service id, which
 * allows comparing the sum across all instances with the master's
 * {@code messages_forwarded_total}.</p>
 */
@RestController
public class UpdateReceiverController {

    private static final Logger log = LoggerFactory.getLogger(UpdateReceiverController.class);

    private final String wsId;
    private final Counter receivedCounter;

    public UpdateReceiverController(@Value("${ws.id}") String wsId, MeterRegistry meterRegistry) {
        this.wsId = wsId;
        this.receivedCounter = Counter.builder("messages.received")
                .description("Number of update messages received from a socket master")
                .tag("wsId", wsId)
                .register(meterRegistry);
    }

    @PostMapping("/receive-update")
    public ResponseEntity<Map<String, Object>> receiveUpdate(@RequestBody UpdateMessage update) {
        receivedCounter.increment();
        log.debug("{} received event {} for project {}", wsId, update.eventId(), update.projectId());

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "accepted");
        response.put("wsId", wsId);
        response.put("eventId", update.eventId());
        return ResponseEntity.ok(response);
    }
}
