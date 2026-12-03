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
 * RTS_SESSION_NOT_LIVE, RTS_RUN_ENDED, RTS_BATCH_CLOSED.
 */
public interface SessionAccess {

    /** role: COORDINATOR or PARTICIPANT. liveStatus: NOT_STARTED, LIVE or ENDED. launchedOn: epoch ms or null. */
    record Access(String role, String liveStatus, Long launchedOn) {
    }

    Mono<Access> check(Identity who, RoomKeys.Ids ids, String action, String view, String rtsCode);
}
