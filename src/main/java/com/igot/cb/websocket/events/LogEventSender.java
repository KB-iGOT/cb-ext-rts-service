package com.igot.cb.websocket.events;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** rts.kafka.enabled=false (local runs without Kafka): events are only logged, and count as delivered. */
@Component
@ConditionalOnProperty(name = "rts.kafka.enabled", havingValue = "false")
public class LogEventSender implements EventSender {

    private static final Logger log = LoggerFactory.getLogger(LogEventSender.class);

    public LogEventSender() {
        log.warn("rts.kafka.enabled=false: room events are logged, not sent; answers will not reach reports");
    }

    @Override
    public Mono<Void> send(String key, String json) {
        log.info("EVENT key={} {}", key, json.length() > 500 ? json.substring(0, 500) + "…" : json);
        return Mono.empty();
    }
}
