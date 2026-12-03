package com.igot.cb.loadgen;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Client-side load generator for cb-ext-rts-service: simulates surveys (1 PC + N learners, one WebSocket each).
 * Dashboard: http://host:7017/loadtest.html. API: /loadtest/start, /sessions/{n}, /config, /stop, /status.
 */
@SpringBootApplication
public class LoadGenApplication {
    public static void main(String[] args) {
        SpringApplication.run(LoadGenApplication.class, args);
    }
}
