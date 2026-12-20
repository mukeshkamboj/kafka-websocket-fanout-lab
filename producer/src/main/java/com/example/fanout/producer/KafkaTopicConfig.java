package com.example.fanout.producer;

import com.example.fanout.common.LabConstants;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the Kafka topic explicitly so the lab never depends on broker-side
 * defaults. The topic must have exactly one partition: the active master has to
 * see the complete event stream to perform global fan-out.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic projectUpdatesTopic() {
        return TopicBuilder.name(LabConstants.UPDATES_TOPIC)
                .partitions(1)
                .replicas(1)
                .build();
    }
}
