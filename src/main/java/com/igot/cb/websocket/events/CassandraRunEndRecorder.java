package com.igot.cb.websocket.events;

import com.igot.cb.rtsapi.service.LaunchService;
import com.igot.cb.rtsapi.service.LaunchService.Target;
import com.igot.cb.websocket.store.RoomKeys;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** rts.auth.access=cassandra: the launch row becomes ENDED once (see LaunchService.end). */
@Component
@ConditionalOnProperty(name = "rts.auth.access", havingValue = "cassandra")
public class CassandraRunEndRecorder implements RunEndRecorder {

    private static final Logger log = LoggerFactory.getLogger(CassandraRunEndRecorder.class);

    private final LaunchService launches;

    public CassandraRunEndRecorder(LaunchService launches) {
        this.launches = launches;
    }

    @Override
    public Mono<Void> ended(RoomKeys.Ids ids, String reason, String endedBy, long endedOn, long joinedCount) {
        if (ids == null || !ids.complete()) {
            return Mono.empty();
        }
        Target t = new Target(ids.programId(), ids.batchId(), ids.sessionId(), ids.groupId());
        return launches.end(t, endedBy, Instant.ofEpochMilli(endedOn), reason, Math.toIntExact(joinedCount))
                .then()
                .onErrorResume(e -> {
                    log.warn("End of room {} not recorded in Cassandra: {}", ids.roomKey(), e.toString());
                    return Mono.empty();
                });
    }
}
