package com.example.fanout.websocket.health;

import com.example.fanout.websocket.registration.RegistrationClient;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * Reports DOWN until this WebSocket service has successfully registered with
 * every configured socket master.
 *
 * <p>Docker Compose uses {@code /actuator/health} as the container healthcheck.
 * The producer depends on all WebSocket services being healthy, which guarantees
 * that no traffic is generated before the routing tables exist. Without this,
 * the produced and forwarded counters would differ due to startup messages that
 * had no subscribers yet.</p>
 */
@Component("registrationHealthIndicator")
public class RegistrationHealthIndicator implements HealthIndicator {

    private final RegistrationClient registrationClient;

    public RegistrationHealthIndicator(RegistrationClient registrationClient) {
        this.registrationClient = registrationClient;
    }

    @Override
    public Health health() {
        if (registrationClient.isFullyRegistered()) {
            return Health.up()
                    .withDetail("masters", registrationClient.confirmedMasters())
                    .build();
        }
        return Health.down()
                .withDetail("reason", "Not registered with all socket masters yet")
                .withDetail("configuredMasters", registrationClient.masterUrls())
                .withDetail("confirmedMasters", registrationClient.confirmedMasters())
                .build();
    }
}
