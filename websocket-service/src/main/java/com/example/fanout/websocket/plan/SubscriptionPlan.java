package com.example.fanout.websocket.plan;

import com.example.fanout.common.LabConstants;
import com.example.fanout.common.RegistrationRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.LongStream;

/**
 * Owns the simulated subscription plan of one WebSocket service.
 *
 * <p>At startup the configured user range is parsed (for example {@code 1-1000})
 * and every user is assigned {@value LabConstants#PROJECTS_PER_USER} distinct
 * random project ids from 1..200. The resulting map is what gets registered with
 * both socket masters and is never mutated afterwards.</p>
 */
@Component
public class SubscriptionPlan {

    private static final Logger log = LoggerFactory.getLogger(SubscriptionPlan.class);

    private final String wsId;
    private final String userRange;
    private final Map<Long, List<Long>> userProjects;

    public SubscriptionPlan(@Value("${ws.id}") String wsId,
                            @Value("${ws.user-range}") String userRange) {
        this.wsId = wsId;
        this.userRange = userRange;

        long[] bounds = parseRange(userRange);
        this.userProjects = generateSubscriptions(bounds[0], bounds[1]);

        long pairs = userProjects.values().stream().mapToLong(List::size).sum();
        log.info("{} owns users {}..{}: {} users, {} user/project subscriptions",
                wsId, bounds[0], bounds[1], userProjects.size(), pairs);
    }

    public String wsId() {
        return wsId;
    }

    public String userRange() {
        return userRange;
    }

    public Map<Long, List<Long>> userProjects() {
        return userProjects;
    }

    public RegistrationRequest toRegistrationRequest() {
        return new RegistrationRequest(wsId, userRange, userProjects);
    }

    private Map<Long, List<Long>> generateSubscriptions(long firstUser, long lastUser) {
        List<Long> allProjects = LongStream
                .rangeClosed(LabConstants.MIN_PROJECT_ID, LabConstants.MAX_PROJECT_ID)
                .boxed()
                .toList();

        Random random = new Random();
        Map<Long, List<Long>> assignments = new LinkedHashMap<>();
        for (long userId = firstUser; userId <= lastUser; userId++) {
            List<Long> shuffled = new ArrayList<>(allProjects);
            Collections.shuffle(shuffled, random);
            assignments.put(userId, List.copyOf(shuffled.subList(0, LabConstants.PROJECTS_PER_USER)));
        }
        return Collections.unmodifiableMap(assignments);
    }

    private static long[] parseRange(String range) {
        if (range == null || range.isBlank()) {
            throw new IllegalArgumentException("ws.user-range must be set, e.g. 1-1000");
        }
        String[] parts = range.split("-", -1);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Invalid user range '" + range + "', expected <from>-<to>");
        }
        try {
            long from = Long.parseLong(parts[0].trim());
            long to = Long.parseLong(parts[1].trim());
            if (from < 1 || to < from) {
                throw new IllegalArgumentException(
                        "Invalid user range '" + range + "': from must be >= 1 and <= to");
            }
            return new long[]{from, to};
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid user range '" + range + "'", e);
        }
    }
}
