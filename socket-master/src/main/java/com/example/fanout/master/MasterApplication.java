package com.example.fanout.master;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point of the socket master.
 *
 * <p>Two identical containers ({@code master-1} and {@code master-2}) run this
 * application. Redis elects one of them as active; only that instance starts the
 * Kafka consumer. The standby subscribes to the Redis mapping channel so its
 * routing table is always identical and a failover needs no rebuild.</p>
 */
@SpringBootApplication
@EnableScheduling
public class MasterApplication {

    public static void main(String[] args) {
        SpringApplication.run(MasterApplication.class, args);
    }
}
