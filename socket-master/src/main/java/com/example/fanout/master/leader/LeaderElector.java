package com.example.fanout.master.leader;

import com.example.fanout.common.LabConstants;
import com.example.fanout.master.kafka.KafkaConsumerManager;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Redis based active/standby election.
 *
 * <p>Protocol:</p>
 * <ul>
 *   <li>Acquire: {@code SET socket-master:leader <MASTER_ID> NX EX 5}.</li>
 *   <li>Renew: every 2 s the leader extends the TTL to 5 s, but only if the key
 *       still contains its own id (compare-and-expire Lua script).</li>
 *   <li>Standby: every 2 s it tries to acquire the key. If the leader dies the
 *       key expires and one standby is promoted.</li>
 * </ul>
 *
 * <p>Demotion also happens when a renewal reveals that another instance owns the
 * key, or when Redis is unreachable during renewal. Both cases stop the Kafka
 * consumer, preventing a split-brain fan-out.</p>
 */
@Component
public class LeaderElector {

    private static final Logger log = LoggerFactory.getLogger(LeaderElector.class);

    /** Extend the TTL only when the lock value is still ours. */
    private static final RedisScript<Long> RENEW_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then "
                    + "return redis.call('expire', KEYS[1], tonumber(ARGV[2])) "
                    + "else return 0 end",
            Long.class);

    /** Release the lock during graceful shutdown, but only if we own it. */
    private static final RedisScript<Long> RELEASE_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then "
                    + "return redis.call('del', KEYS[1]) "
                    + "else return 0 end",
            Long.class);

    private final StringRedisTemplate redisTemplate;
    private final KafkaConsumerManager consumerManager;
    private final String masterId;
    private final long lockTtlSeconds;

    private volatile boolean leader;

    public LeaderElector(StringRedisTemplate redisTemplate,
                         KafkaConsumerManager consumerManager,
                         MeterRegistry meterRegistry,
                         @Value("${master.id}") String masterId,
                         @Value("${master.election.ttl-seconds:5}") long lockTtlSeconds) {
        this.redisTemplate = redisTemplate;
        this.consumerManager = consumerManager;
        this.masterId = masterId;
        this.lockTtlSeconds = lockTtlSeconds;

        Gauge.builder("master.is.leader", this, LeaderElector::gaugeValue)
                .description("1 when this instance currently owns the socket master lock, otherwise 0")
                .tag("master", masterId)
                .register(meterRegistry);
    }

    /**
     * Single election heartbeat. The default Spring scheduler runs this on one
     * thread, so ticks cannot overlap.
     */
    @Scheduled(fixedDelayString = "${master.election.interval-ms:2000}",
            initialDelayString = "${master.election.initial-delay-ms:2000}")
    public void electionTick() {
        try {
            if (leader) {
                renewLeadership();
            } else {
                tryAcquireLeadership();
            }
        } catch (Exception e) {
            log.error("Leader election cycle failed for {}", masterId, e);
            if (leader) {
                // We can no longer prove ownership: stepping down is safer than
                // risking two active masters forwarding the same event.
                demote("Redis error while renewing the leader lock");
            }
        }
    }

    private void tryAcquireLeadership() {
        Boolean acquired = redisTemplate.opsForValue().setIfAbsent(
                LabConstants.LEADER_KEY, masterId, Duration.ofSeconds(lockTtlSeconds));

        if (Boolean.TRUE.equals(acquired)) {
            promote();
        } else {
            log.debug("{} is standby; lock is held or contended", masterId);
        }
    }

    private void renewLeadership() {
        Long renewed = redisTemplate.execute(
                RENEW_SCRIPT,
                List.of(LabConstants.LEADER_KEY),
                masterId,
                Long.toString(lockTtlSeconds));

        if (renewed == null || renewed == 0L) {
            demote("Leader lock was lost or expired");
        }
    }

    private void promote() {
        if (leader) {
            return;
        }
        leader = true;
        consumerManager.start();
        log.info("*** {} promoted to ACTIVE socket master ***", masterId);
    }

    private void demote(String reason) {
        boolean wasLeader = leader;
        leader = false;
        consumerManager.stop();
        if (wasLeader) {
            log.warn("*** {} demoted to STANDBY ({}) ***", masterId, reason);
        }
    }

    public boolean isLeader() {
        return leader;
    }

    public String getMasterId() {
        return masterId;
    }

    private double gaugeValue() {
        return leader ? 1.0 : 0.0;
    }

    /**
     * Graceful stop: stop consuming before releasing the lock so the standby
     * cannot start a parallel consumer while this instance is still committing
     * offsets.
     *
     * <p>{@link ContextClosedEvent} fires before singleton destruction, which is
     * important: the Redis connection factory is still open here. Using
     * {@code @PreDestroy} would run after Redis has been stopped and the lock
     * would simply expire after its TTL.</p>
     */
    @EventListener(ContextClosedEvent.class)
    public void onContextClosed() {
        try {
            consumerManager.stop();
            if (leader) {
                redisTemplate.execute(RELEASE_SCRIPT, List.of(LabConstants.LEADER_KEY), masterId);
                leader = false;
                log.info("Released leader lock during shutdown of {}", masterId);
            }
        } catch (Exception e) {
            log.warn("Could not release leader lock during shutdown: {}", e.getMessage());
        }
    }
}
