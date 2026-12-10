package com.igot.cb.websocket;

import com.igot.cb.websocket.events.EventSender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Tests: records the room events instead of sending them to Kafka; can be told to fail (Kafka down). Not there when a
 * test turns Kafka on (rts.kafka.enabled=true, embedded broker): then the real KafkaEventSender sends them.
 */
@Component
@Primary
@ConditionalOnProperty(name = "rts.kafka.enabled", havingValue = "false")
public class RecordingEventSender implements EventSender {

    public record Sent(String key, JsonNode event) {
    }

    final List<Sent> sent = new CopyOnWriteArrayList<>();
    volatile boolean down;
    private final ObjectMapper mapper;

    public RecordingEventSender(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Mono<Void> send(String key, String json) {
        if (down) {
            return Mono.error(new IllegalStateException("Kafka down (test)"));
        }
        try {
            sent.add(new Sent(key, mapper.readTree(json)));
        } catch (Exception e) {
            return Mono.error(e);
        }
        return Mono.empty();
    }

    /** The events of one Kafka key (one room), in the order sent. */
    List<JsonNode> of(String key) {
        return sent.stream().filter(s -> s.key().equals(key)).map(Sent::event).toList();
    }

    /** Waits up to 15 s for an event of this key matching the test. */
    JsonNode await(String key, Predicate<JsonNode> test) throws InterruptedException {
        long until = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < until) {
            for (JsonNode e : of(key)) {
                if (test.test(e)) {
                    return e;
                }
            }
            Thread.sleep(50);
        }
        throw new AssertionError("No matching event for " + key + "; sent: " + of(key));
    }
}
