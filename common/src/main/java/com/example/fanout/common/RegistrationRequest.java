package com.example.fanout.common;

import java.util.List;
import java.util.Map;

/**
 * Registration document sent by a WebSocket service to both socket masters.
 *
 * <p>The same document is republished on the Redis channel
 * {@code mapping-updates} so that the standby master can maintain an identical,
 * always warm routing table. Registration is idempotent: sending it twice simply
 * replaces the previous routing information of the same {@code wsId}.</p>
 *
 * @param wsId         logical WebSocket service id; it is also the Docker service
 *                     hostname used by the master when forwarding updates
 *                     (for example {@code ws-1})
 * @param userRange    human readable description of the user range owned by the
 *                     service, for example {@code 1-1000}
 * @param userProjects every user served by this instance mapped to the project
 *                     ids they are interested in
 */
public record RegistrationRequest(
        String wsId,
        String userRange,
        Map<Long, List<Long>> userProjects
) {
    public RegistrationRequest {
        // Defensive default so a malformed body cannot introduce a null map into
        // the routing registry. Missing keys are represented as "no subscriptions".
        if (userProjects == null) {
            userProjects = Map.of();
        }
    }
}
