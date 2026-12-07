package com.igot.cb.websocket.auth;

import com.igot.cb.websocket.store.RoomKeys;
import java.time.Duration;
import reactor.core.publisher.Mono;

/** One-time passes in Redis: written by #14 validate (any pod), read once by the WebSocket module (any pod). */
public interface AuthStore {

    String COORDINATOR = "COORDINATOR";
    String PARTICIPANT = "PARTICIPANT";
    String DECK = "DECK";
    String STAGE = "STAGE";
    String LAUNCH = "LAUNCH";
    String JOIN = "JOIN";

    /**
     * Who a socket is, decided by #14 validate (Tech Design 4.4): role COORDINATOR or PARTICIPANT; view DECK (the PC's
     * controls, and every learner) or STAGE (read-only Stage View of a coordinator); the room's ids and roomKey.
     */
    record Pass(String userId, String name, String role, String view, String programId, String batchId,
            String sessionId, String groupId, String roomKey) {

        boolean coordinator() {
            return COORDINATOR.equals(role);
        }

        boolean stage() {
            return STAGE.equals(view);
        }

        public RoomKeys.Ids ids() {
            return new RoomKeys.Ids(programId, batchId, sessionId, groupId);
        }
    }

    Mono<Void> putPass(String id, Pass pass, Duration ttl);

    /** The pass, removed in the same step (single use); empty if unknown, used or expired. */
    Mono<Pass> takePass(String id);
}
