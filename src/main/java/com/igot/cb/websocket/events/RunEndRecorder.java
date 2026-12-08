package com.igot.cb.websocket.events;

import com.igot.cb.websocket.store.RoomKeys;
import reactor.core.publisher.Mono;

/**
 * Records that a room's run ended, in the launch's store of record (rts_session_link with rts.auth.access=cassandra),
 * so #14 refuses it afterwards and the batch session list shows ENDED. Called once per room end, after Redis has the
 * room ENDED; failures are logged and never fail the end itself (the Redis room is already closed).
 */
public interface RunEndRecorder {

    /** endedBy: the coordinator who pressed End, else null. endedOn: epoch ms. */
    Mono<Void> ended(RoomKeys.Ids ids, String reason, String endedBy, long endedOn, long joinedCount);
}
