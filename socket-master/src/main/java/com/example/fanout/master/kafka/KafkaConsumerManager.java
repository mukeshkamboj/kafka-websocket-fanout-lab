package com.example.fanout.master.kafka;

import com.example.fanout.common.LabConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.stereotype.Component;

/**
 * Owns the lifecycle of the master Kafka consumer.
 *
 * <p>Spring Boot does not start this container automatically. The leader elector
 * starts it on promotion and stops it on demotion. Since the container is
 * created once and only toggled, a failover is a simple start of an already
 * configured consumer rather than a costly bean initialisation.</p>
 *
 * <p>Both masters share the consumer group {@code socket-master-group}:
 * offsets are therefore committed to the same group and the new leader resumes
 * where the old one stopped. Because the topic has a single partition and only
 * the leader consumes, there are no steady-state rebalance issues.</p>
 */
@Component
public class KafkaConsumerManager {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerManager.class);

    private final ConcurrentMessageListenerContainer<String, String> container;

    public KafkaConsumerManager(ConsumerFactory<String, String> consumerFactory,
                                MessageForwarder messageForwarder) {

        ContainerProperties properties = new ContainerProperties(LabConstants.UPDATES_TOPIC);
        properties.setMessageListener(messageForwarder);
        properties.setAckMode(ContainerProperties.AckMode.RECORD);
        properties.setPollTimeout(1_000);
        properties.setShutdownTimeout(5_000);

        this.container = new ConcurrentMessageListenerContainer<>(consumerFactory, properties);
        this.container.setConcurrency(1);
        this.container.setAutoStartup(false);
        this.container.setBeanName("socket-master-kafka-consumer");
    }

    /** Idempotent; called by the leader elector upon promotion. */
    public synchronized void start() {
        if (container.isRunning()) {
            return;
        }
        log.info("Starting Kafka consumer (topic={}, group={})",
                LabConstants.UPDATES_TOPIC, LabConstants.CONSUMER_GROUP_ID);
        container.start();
    }

    /** Idempotent; called upon demotion and during graceful shutdown. */
    public synchronized void stop() {
        if (!container.isRunning()) {
            return;
        }
        log.info("Stopping Kafka consumer");
        container.stop();
    }

    public boolean isRunning() {
        return container.isRunning();
    }
}
