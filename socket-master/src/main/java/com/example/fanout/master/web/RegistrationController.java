package com.example.fanout.master.web;

import com.example.fanout.common.LabConstants;
import com.example.fanout.common.RegistrationRequest;
import com.example.fanout.master.registry.MappingRegistry;
import com.example.fanout.master.registry.MappingUpdatePublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Registration endpoint used by every WebSocket service.
 *
 * <p>The document is applied to the local routing table <em>and</em> published on
 * Redis so the standby is updated in the same request. WebSocket services call
 * both masters directly; the Pub/Sub broadcast additionally protects against
 * one master being briefly unreachable.</p>
 */
@RestController
public class RegistrationController {

    private static final Logger log = LoggerFactory.getLogger(RegistrationController.class);

    private final MappingRegistry registry;
    private final MappingUpdatePublisher publisher;

    public RegistrationController(MappingRegistry registry, MappingUpdatePublisher publisher) {
        this.registry = registry;
        this.publisher = publisher;
    }

    @PostMapping("/register")
    public Map<String, Object> register(@RequestBody RegistrationRequest request) {
        validate(request);

        boolean changed = registry.apply(request);
        publisher.publish(request);

        if (changed) {
            log.info("Registered {} (range {}, {} distinct projects); {} services known / {} project buckets",
                    request.wsId(), request.userRange(), distinctProjects(request),
                    registry.registeredServiceCount(), registry.projectCount());
        } else {
            log.debug("Refreshed registration for {} (routing unchanged)", request.wsId());
        }

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("status", "accepted");
        response.put("wsId", request.wsId());
        response.put("projects", distinctProjects(request));
        response.put("registeredServices", registry.registeredServiceCount());
        return response;
    }

    private static void validate(RegistrationRequest request) {
        if (request == null) {
            throw new IllegalArgumentException("Registration body is required");
        }
        if (request.wsId() == null || request.wsId().isBlank()) {
            throw new IllegalArgumentException("wsId is required");
        }
        if (request.userProjects() == null) {
            throw new IllegalArgumentException("userProjects is required");
        }
        for (Map.Entry<Long, List<Long>> entry : request.userProjects().entrySet()) {
            if (entry.getKey() == null) {
                throw new IllegalArgumentException("userProjects contains a null user id");
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException(
                        "userProjects contains a null project list for user " + entry.getKey());
            }
            for (Long projectId : entry.getValue()) {
                if (projectId == null
                        || projectId < LabConstants.MIN_PROJECT_ID
                        || projectId > LabConstants.MAX_PROJECT_ID) {
                    throw new IllegalArgumentException("Invalid project id " + projectId
                            + " for user " + entry.getKey());
                }
            }
        }
    }

    private static long distinctProjects(RegistrationRequest request) {
        return request.userProjects().values().stream()
                .filter(list -> list != null)
                .flatMap(List::stream)
                .distinct()
                .count();
    }
}
