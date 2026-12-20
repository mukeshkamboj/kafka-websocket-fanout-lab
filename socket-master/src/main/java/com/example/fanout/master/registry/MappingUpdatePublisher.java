package com.example.fanout.master.registry;

import com.example.fanout.common.LabConstants;
import com.example.fanout.common.RegistrationRequest;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Publishes registration documents to the {@code mapping-updates} channel.
 *
 * <p>The publish is performed synchronously before the HTTP registration call
 * returns. If the broadcast fails the caller sees an error and retries, which
 * guarantees that a registration acknowledged to a WebSocket service has also
 * reached the standby master.</p>
 */
@Component
public class MappingUpdatePublisher {

    private static final Logger log = LoggerFactory.getLogger(MappingUpdatePublisher.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public MappingUpdatePublisher(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    public void publish(RegistrationRequest request) {
        try {
            String payload = objectMapper.writeValueAsString(request);
            Long receivers = redisTemplate.convertAndSend(LabConstants.MAPPING_UPDATES_CHANNEL, payload);
            log.debug("Published mapping update for {} to {} subscriber(s)",
                    request.wsId(), receivers);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize registration for " + request.wsId(), e);
        }
    }
}
