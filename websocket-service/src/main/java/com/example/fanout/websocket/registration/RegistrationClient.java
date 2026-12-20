package com.example.fanout.websocket.registration;

import com.example.fanout.common.RegistrationRequest;
import com.example.fanout.websocket.plan.SubscriptionPlan;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Registers this WebSocket service with <strong>both</strong> socket masters.
 *
 * <p>Registration is retried on a schedule: it covers startup races (a master
 * may still be booting) and also re-seeds a master that was restarted, because a
 * fresh master starts with an empty routing table. Re-registration is
 * idempotent on the master side.</p>
 *
 * <p>{@link #isFullyRegistered()} becomes true only when both masters accepted
 * the latest attempt. The actuator health endpoint uses it so that
 * {@code docker compose} does not start the producer before routing is ready.</p>
 */
@Component
public class RegistrationClient {

    private static final Logger log = LoggerFactory.getLogger(RegistrationClient.class);

    private final RestClient restClient;
    private final ObjectMapper objectMapper;
    private final List<String> masterUrls;
    private final RegistrationRequest registrationRequest;
    private final Set<String> confirmedMasters = ConcurrentHashMap.newKeySet();

    public RegistrationClient(SubscriptionPlan subscriptionPlan,
                              ObjectMapper objectMapper,
                              @Value("${ws.master-urls}") String masterUrls) {
        this.objectMapper = objectMapper;
        this.registrationRequest = subscriptionPlan.toRegistrationRequest();
        this.masterUrls = Arrays.stream(masterUrls.split(","))
                .map(String::trim)
                .filter(url -> !url.isEmpty())
                .toList();
        if (this.masterUrls.isEmpty()) {
            throw new IllegalArgumentException("ws.master-urls must contain at least one master URL");
        }

        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(1_000);
        requestFactory.setReadTimeout(3_000);
        this.restClient = RestClient.builder().requestFactory(requestFactory).build();
    }

    @Scheduled(fixedDelayString = "${ws.registration-interval-ms:15000}",
            initialDelayString = "${ws.registration-initial-delay-ms:2000}")
    public void registerWithMasters() {
        final String payload;
        try {
            payload = objectMapper.writeValueAsString(registrationRequest);
        } catch (JsonProcessingException e) {
            log.error("Could not serialize registration document for {}", registrationRequest.wsId(), e);
            return;
        }

        for (String masterUrl : masterUrls) {
            try {
                restClient.post()
                        .uri(masterUrl + "/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(payload)
                        .retrieve()
                        .toBodilessEntity();

                if (confirmedMasters.add(masterUrl)) {
                    log.info("{} registered with socket master {} ({} of {} masters confirmed)",
                            registrationRequest.wsId(), masterUrl,
                            confirmedMasters.size(), masterUrls.size());
                }
            } catch (Exception e) {
                if (confirmedMasters.remove(masterUrl)) {
                    log.warn("{} lost registration with socket master {}: {}",
                            registrationRequest.wsId(), masterUrl, e.getMessage());
                } else {
                    log.warn("{} could not register with socket master {}: {}",
                            registrationRequest.wsId(), masterUrl, e.getMessage());
                }
            }
        }
    }

    public boolean isFullyRegistered() {
        return confirmedMasters.size() == masterUrls.size();
    }

    public Set<String> confirmedMasters() {
        return Set.copyOf(confirmedMasters);
    }

    public List<String> masterUrls() {
        return masterUrls;
    }
}
