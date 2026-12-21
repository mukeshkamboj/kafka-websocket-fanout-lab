package com.example.fanout.websocket;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point of the simulated WebSocket service.
 *
 * <p>Ten containers of this application ({@code ws-1} ... {@code ws-10}) split
 * the user space into ranges of 1,000 users. The service does not open real
 * WebSocket connections: it registers its subscription map with both masters and
 * exposes {@code POST /receive-update}, which stands in for a socket push.</p>
 */
@SpringBootApplication
@EnableScheduling
public class WebSocketServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(WebSocketServiceApplication.class, args);
    }
}
