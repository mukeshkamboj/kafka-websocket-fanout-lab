package com.example.fanout.master.web;

import com.example.fanout.master.kafka.KafkaConsumerManager;
import com.example.fanout.master.leader.LeaderElector;
import com.example.fanout.master.registry.MappingRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Small operational endpoint used by the README to identify which container is
 * currently active. Prometheus remains the primary observability surface.
 */
@RestController
public class MasterStatusController {

    private final LeaderElector leaderElector;
    private final MappingRegistry registry;
    private final KafkaConsumerManager consumerManager;

    public MasterStatusController(LeaderElector leaderElector,
                                  MappingRegistry registry,
                                  KafkaConsumerManager consumerManager) {
        this.leaderElector = leaderElector;
        this.registry = registry;
        this.consumerManager = consumerManager;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("masterId", leaderElector.getMasterId());
        status.put("leader", leaderElector.isLeader());
        status.put("consumerRunning", consumerManager.isRunning());
        status.put("registeredWebSocketServices", registry.registeredServiceCount());
        status.put("projectBuckets", registry.projectCount());
        return status;
    }
}
