package com.example.fanout.master.registry;

import com.example.fanout.common.RegistrationRequest;
import org.springframework.stereotype.Component;

import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory routing table of the master.
 *
 * <p>Two views are maintained:</p>
 * <ul>
 *   <li>{@code registrations}: wsId -&gt; last registration document, used to
 *       replace the subscriptions of a re-registering service without leaving
 *       stale entries behind.</li>
 *   <li>{@code projectToServices}: projectId -&gt; set of wsIds. This is the map
 *       consulted on the hot path for every Kafka record.</li>
 * </ul>
 *
 * <p>The fast read path is lock free. Updates take a dedicated lock because a
 * registration touches many buckets and the registry must never expose a
 * half-applied document.</p>
 */
@Component
public class MappingRegistry {

    private final Map<String, RegistrationRequest> registrations = new ConcurrentHashMap<>();
    private final Map<Long, Set<String>> projectToServices = new ConcurrentHashMap<>();

    /** Serialises registration updates (also used by the Pub/Sub subscriber). */
    private final Object updateLock = new Object();

    /**
     * Applies a registration document idempotently. If the same {@code wsId}
     * registers again, only the subscription differences are merged so that the
     * hot routing table stays stable for ongoing readers.
     *
     * @return {@code true} when the routing table changed, {@code false} for a
     *         no-op re-registration (used to keep periodic refresh logs quiet)
     */
    public boolean apply(RegistrationRequest request) {
        Objects.requireNonNull(request, "request");
        String wsId = Objects.requireNonNull(request.wsId(), "wsId");

        synchronized (updateLock) {
            RegistrationRequest previous = registrations.put(wsId, request);

            Set<Long> oldProjects = projectsOf(previous);
            Set<Long> newProjects = projectsOf(request);
            boolean changed = previous == null || !oldProjects.equals(newProjects);

            for (Long projectId : oldProjects) {
                if (!newProjects.contains(projectId)) {
                    removeSubscription(projectId, wsId);
                }
            }

            for (Long projectId : newProjects) {
                projectToServices
                        .computeIfAbsent(projectId, ignored -> ConcurrentHashMap.newKeySet())
                        .add(wsId);
            }

            return changed;
        }
    }

    /**
     * Returns the set of WebSocket services interested in a project. The returned
     * set is safe to iterate while a concurrent registration is being applied.
     */
    public Set<String> servicesFor(long projectId) {
        return projectToServices.getOrDefault(projectId, Set.of());
    }

    public int registeredServiceCount() {
        return registrations.size();
    }

    public int projectCount() {
        return projectToServices.size();
    }

    private void removeSubscription(Long projectId, String wsId) {
        Set<String> services = projectToServices.get(projectId);
        if (services == null) {
            return;
        }
        services.remove(wsId);
        if (services.isEmpty()) {
            projectToServices.remove(projectId, services);
        }
    }

    private static Set<Long> projectsOf(RegistrationRequest request) {
        if (request == null || request.userProjects() == null) {
            return Set.of();
        }
        Set<Long> projects = new HashSet<>();
        request.userProjects().values().forEach(userProjects -> {
            if (userProjects != null) {
                userProjects.stream().filter(Objects::nonNull).forEach(projects::add);
            }
        });
        return projects;
    }
}
