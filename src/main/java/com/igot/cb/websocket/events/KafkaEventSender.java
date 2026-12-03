package com.igot.cb.websocket.events;

import com.igot.cb.RtsSettings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * rts.kafka.enabled=true (every real environment): the producer settings are spring.kafka.producer.* (acks=all,
 * idempotence, max.block.ms 2 s). send() can still block while the producer fetches topic metadata, so it runs on
 * boundedElastic, never on a Netty thread.
 */
@Component
@ConditionalOnProperty(name = "rts.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class KafkaEventSender implements EventSender {

    private static final Logger log = LoggerFactory.getLogger(KafkaEventSender.class);

    private final KafkaTemplate<String, String> kafka;
    private final String topic;

    public KafkaEventSender(KafkaTemplate<String, String> kafka, RtsSettings settings) {
        this.kafka = kafka;
        this.topic = settings.kafka().topic();
        log.info("Room events go to Kafka topic {}", topic);
    }

    @Override
    public Mono<Void> send(String key, String json) {
        return Mono.fromFuture(() -> kafka.send(topic, key, json)).subscribeOn(Schedulers.boundedElastic()).then();
    }
}
