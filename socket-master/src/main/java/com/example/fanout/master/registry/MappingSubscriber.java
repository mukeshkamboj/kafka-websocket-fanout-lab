package com.example.fanout.master.registry;

import com.example.fanout.common.RegistrationRequest;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Applies registration changes received on the {@code mapping-updates} Redis
 * channel.
 *
 * <p>Both masters subscribe. The master that served the HTTP registration also
 * receives its own broadcast; applying the document twice is harmless because
 * {@link MappingRegistry#apply(RegistrationRequest)} is idempotent. This keeps
 * the standby perfectly warm without any state rebuild on promotion.</p>
 */
@Component
public class MappingSubscriber implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(MappingSubscriber.class);

    private final MappingRegistry registry;
    private final ObjectMapper objectMapper;

    public MappingSubscriber(MappingRegistry registry, ObjectMapper objectMapper) {
        this.registry = registry;
        this.objectMapper = objectMapper;
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String payload = new String(message.getBody(), StandardCharsets.UTF_8);
        try {
            RegistrationRequest request = objectMapper.readValue(payload, RegistrationRequest.class);
            registry.apply(request);
            log.debug("Applied mapping update for {} from Redis Pub/Sub ({} project buckets)",
                    request.wsId(), registry.projectCount());
        } catch (Exception e) {
            // A malformed broadcast must never kill the subscription thread.
            log.error("Ignoring malformed mapping update: {}", payload, e);
        }
    }
}
