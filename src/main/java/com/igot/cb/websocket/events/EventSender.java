package com.igot.cb.websocket.events;

import reactor.core.publisher.Mono;

/** Sends one event to the rts.response topic; completes when Kafka has acknowledged it (acks=all). */
public interface EventSender {

    Mono<Void> send(String key, String json);
}
