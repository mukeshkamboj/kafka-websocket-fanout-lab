package com.example.fanout.master.kafka;

import com.example.fanout.common.UpdateMessage;
import com.example.fanout.master.registry.MappingRegistry;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Kafka listener of the active master.
 *
 * <p>For every update the routing table is consulted and the original JSON is
 * POSTed to every interested WebSocket service in parallel (virtual threads).
 * Only successful HTTP calls increment {@code messages_forwarded_total}, which
 * makes the counter directly comparable with the sum of
 * {@code messages_received_total} across all WebSocket services.</p>
 */
@Component
public class MessageForwarder implements MessageListener<String, String> {

    private static final Logger log = LoggerFactory.getLogger(MessageForwarder.class);

    private final MappingRegistry registry;
    private final ObjectMapper objectMapper;
    private final RestClient restClient;
    private final Counter forwardedCounter;
    private final Counter dispatchedCounter;
    private final String forwardUrlTemplate;

    /** Fan-out happens on cheap virtual threads; no pool sizing required. */
    private final ExecutorService fanOutExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public MessageForwarder(MappingRegistry registry,
                            ObjectMapper objectMapper,
                            MeterRegistry meterRegistry,
                            @Value("${master.forward-url-template:http://%s:8080/receive-update}")
                            String forwardUrlTemplate) {
        this.registry = registry;
        this.objectMapper = objectMapper;
        this.forwardUrlTemplate = forwardUrlTemplate;

        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(500);
        requestFactory.setReadTimeout(1_500);
        this.restClient = RestClient.builder().requestFactory(requestFactory).build();

        this.forwardedCounter = Counter.builder("messages.forwarded")
                .description("Number of update messages successfully delivered to a WebSocket service")
                .register(meterRegistry);
        this.dispatchedCounter = Counter.builder("messages.dispatched")
                .description("Number of Kafka records that were delivered to at least one WebSocket service")
                .register(meterRegistry);
    }

    @Override
    public void onMessage(ConsumerRecord<String, String> record) {
        final UpdateMessage message;
        try {
            message = objectMapper.readValue(record.value(), UpdateMessage.class);
        } catch (JsonProcessingException e) {
            log.warn("Discarding malformed Kafka record at partition={} offset={}: {}",
                    record.partition(), record.offset(), e.getMessage());
            return;
        }

        Set<String> targets = registry.servicesFor(message.projectId());
        if (targets.isEmpty()) {
            // Valid state: nobody subscribed to this project. The producer counter
            // will be higher than the forwarded counter for this event.
            log.debug("No WebSocket service subscribed to project {} (event {})",
                    message.projectId(), message.eventId());
            return;
        }

        List<CompletableFuture<Boolean>> deliveries = new ArrayList<>(targets.size());
        for (String wsId : targets) {
            deliveries.add(CompletableFuture.supplyAsync(
                    () -> forward(wsId, record.value()), fanOutExecutor));
        }

        int succeeded = 0;
        int failed = 0;
        for (CompletableFuture<Boolean> delivery : deliveries) {
            try {
                if (Boolean.TRUE.equals(delivery.join())) {
                    succeeded++;
                } else {
                    failed++;
                }
            } catch (CompletionException e) {
                failed++;
                log.debug("Fan-out delivery raised an unexpected error", e);
            }
        }

        if (succeeded > 0) {
            forwardedCounter.increment(succeeded);
            // Per-record view: produced == dispatched when every project has at
            // least one interested WebSocket service.
            dispatchedCounter.increment();
        }
        if (failed > 0) {
            log.warn("Event {} for project {} was delivered to {}/{} WebSocket services",
                    message.eventId(), message.projectId(), succeeded, targets.size());
        }
    }

    private boolean forward(String wsId, String payload) {
        try {
            restClient.post()
                    .uri(forwardUrlTemplate.formatted(wsId))
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(payload)
                    .retrieve()
                    .toBodilessEntity();
            return true;
        } catch (Exception e) {
            log.debug("Forwarding to WebSocket service {} failed: {}", wsId, e.getMessage());
            return false;
        }
    }

    @PreDestroy
    void shutdownExecutor() {
        fanOutExecutor.close();
    }
}
