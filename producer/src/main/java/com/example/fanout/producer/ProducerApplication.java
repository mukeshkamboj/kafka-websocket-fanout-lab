package com.example.fanout.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point of the traffic generator.
 *
 * <p>The application is stateless: it only writes random updates to Kafka and
 * exposes a Prometheus counter so the lab can compare produced, forwarded and
 * received message counts.</p>
 */
@SpringBootApplication
@EnableScheduling
public class ProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProducerApplication.class, args);
    }
}
