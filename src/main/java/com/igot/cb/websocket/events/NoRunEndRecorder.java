package com.igot.cb.websocket.events;

import com.igot.cb.websocket.store.RoomKeys;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** rts.auth.access=demo: the live status is only in Redis, so there is nothing more to record. */
@Component
@ConditionalOnProperty(name = "rts.auth.access", havingValue = "demo", matchIfMissing = true)
public class NoRunEndRecorder implements RunEndRecorder {

    @Override
    public Mono<Void> ended(RoomKeys.Ids ids, String reason, String endedBy, long endedOn, long joinedCount) {
        return Mono.empty();
    }
}
