package com.example.fanout.master.config;

import com.example.fanout.common.LabConstants;
import com.example.fanout.master.registry.MappingSubscriber;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

/**
 * Wires the Redis Pub/Sub listener that keeps the standby master's routing table
 * in sync with the active master.
 *
 * <p>The listener container starts together with the application context, i.e.
 * long before a possible promotion, which removes any rebuild window during a
 * failover.</p>
 */
@Configuration
public class RedisPubSubConfig {

    @Bean
    public RedisMessageListenerContainer mappingUpdatesListenerContainer(
            RedisConnectionFactory connectionFactory,
            MappingSubscriber mappingSubscriber) {

        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener(
                mappingSubscriber,
                new ChannelTopic(LabConstants.MAPPING_UPDATES_CHANNEL));
        return container;
    }
}
