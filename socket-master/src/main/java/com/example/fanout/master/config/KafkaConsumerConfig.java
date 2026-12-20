package com.example.fanout.master.config;

import com.example.fanout.common.LabConstants;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka consumer configuration for the master.
 *
 * <p>The consumer is <strong>not</strong> auto-started by Spring: the
 * {@link com.example.fanout.master.kafka.KafkaConsumerManager} only starts the
 * container while this instance owns the Redis leader lock. Both instances use
 * the same group id so committed offsets are shared after a failover.</p>
 */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<String, String> socketMasterConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${master.id}") String masterId) {

        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, LabConstants.CONSUMER_GROUP_ID);
        properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "socket-master-" + masterId);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Failover tuning: a crashed master's group member is evicted and the
        // pending rebalance is bounded by max.poll.interval.ms. The 5 minute
        // default would make an unclean failover look like an outage.
        properties.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
        properties.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3_000);
        properties.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 20_000);
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10);

        return new DefaultKafkaConsumerFactory<>(properties);
    }

    /**
     * Topic declaration is also present on the producer; keeping it here makes the
     * master independently bootable. One partition is required.
     */
    @Bean
    public NewTopic projectUpdatesTopic() {
        return TopicBuilder.name(LabConstants.UPDATES_TOPIC)
                .partitions(1)
                .replicas(1)
                .build();
    }
}
