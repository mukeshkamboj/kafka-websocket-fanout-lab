package com.example.fanout.producer;

import com.example.fanout.common.LabConstants;
import com.example.fanout.common.UpdateMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Scheduled traffic generator.
 *
 * <p>Every tick produces one JSON update for a random project in the range
 * 1..100. The Kafka record key is the project id, which keeps all updates of a
 * project ordered. Throughput is controlled with the
 * {@code producer.rate-ms} property (default 20 ms, i.e. 50 messages/second).</p>
 */
@Component
public class MessageGenerator {

    private static final Logger log = LoggerFactory.getLogger(MessageGenerator.class);

    private static final List<String> RANDOM_ACTIONS = List.of(
            "card.created",
            "card.moved",
            "card.archived",
            "comment.added",
            "label.attached",
            "member.assigned",
            "checklist.completed",
            "due-date.changed"
    );

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final Counter producedCounter;
    private final AtomicLong sequence = new AtomicLong();

    public MessageGenerator(KafkaTemplate<String, String> kafkaTemplate,
                            ObjectMapper objectMapper,
                            MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.producedCounter = Counter.builder("messages.produced")
                .description("Number of messages successfully written to Kafka")
                .register(meterRegistry);
    }

    /**
     * Generates and sends a single update. {@code fixedRate} keeps the configured
     * cadence even when sending is asynchronous; the Kafka producer pipelines the
     * writes internally.
     */
    @Scheduled(fixedRateString = "${producer.rate-ms:20}")
    public void produce() {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        long projectId = random.nextLong(LabConstants.MIN_PROJECT_ID, LabConstants.MAX_PROJECT_ID + 1);

        UpdateMessage message = new UpdateMessage(
                projectId,
                UUID.randomUUID().toString(),
                System.currentTimeMillis(),
                randomContent(random)
        );

        final String payload;
        try {
            payload = objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            // Serialization of our own simple record should be impossible to fail.
            log.error("Could not serialize update message; skipping tick", e);
            return;
        }

        kafkaTemplate.send(LabConstants.UPDATES_TOPIC, Long.toString(projectId), payload)
                .whenComplete((result, failure) -> {
                    if (failure == null) {
                        producedCounter.increment();
                        if (log.isTraceEnabled()) {
                            log.trace("Produced event {} for project {} at offset {}",
                                    message.eventId(), projectId,
                                    result.getRecordMetadata().offset());
                        }
                    } else {
                        log.warn("Failed to produce event {} for project {}: {}",
                                message.eventId(), projectId, failure.getMessage());
                    }
                });
    }

    private String randomContent(ThreadLocalRandom random) {
        String action = RANDOM_ACTIONS.get(random.nextInt(RANDOM_ACTIONS.size()));
        return action + " seq=" + sequence.incrementAndGet()
                + " nonce=" + Long.toHexString(random.nextLong());
    }
}
