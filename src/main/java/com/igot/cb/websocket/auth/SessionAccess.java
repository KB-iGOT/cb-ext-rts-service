package com.igot.cb.websocket.auth;

import com.igot.cb.websocket.store.RoomKeys;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.IdentityVerifier.Identity;
import reactor.core.publisher.Mono;

/**
 * The checks of #14 validate after the token (Tech Design 4.4): is the batch open and the session in it, is the group
 * placed on this batch session and not ENDED, does the join code match, and is the caller a coordinator (PC,
 * co-trainer, facilitator) or a learner enrolled in this batch. LAUNCH also sets the session LIVE (once).
 * Errors with {@link RtsError}: RTS_FORBIDDEN, RTS_NOT_ENROLLED, RTS_NOT_FOUND, RTS_INVALID_CODE,
 * RTS_SESSION_NOT_LIVE, RTS_RUN_ENDED, RTS_BATCH_CLOSED, RTS_BATCH_NOT_STARTED (batch not running today).
 */
public interface SessionAccess {

    /**
     * role: COORDINATOR or PARTICIPANT. liveStatus: NOT_STARTED, LIVE or ENDED. launchedOn: epoch ms or null. rtsCode:
     * the join code, for coordinators only (null otherwise). updatedOn: the group's version at LAUNCH (epoch ms), so
     * the portal can see whether it changed after it loaded the questions; null otherwise. title: the interaction's
     * title (null when unknown, e.g. demo access).
     */
    record Access(String role, String liveStatus, Long launchedOn, String rtsCode, Long updatedOn, String title) {

        public Access(String role, String liveStatus, Long launchedOn) {
            this(role, liveStatus, launchedOn, null, null, null);
        }
    }

    /** What the caller asks (#14 body) and their token ("Bearer …", for calls made on their behalf). */
    record Ask(String action, String view, String rtsCode, String token) {
    }

    Mono<Access> check(Identity who, RoomKeys.Ids ids, Ask ask);
}
