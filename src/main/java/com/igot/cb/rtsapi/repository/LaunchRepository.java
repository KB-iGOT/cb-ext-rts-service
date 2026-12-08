package com.igot.cb.rtsapi.repository;

import java.time.Instant;
import reactor.core.publisher.Mono;

/**
 * Launches of interactions in batch sessions (rts_session_link, key ((program_id, session_id), batch_id, group_id)):
 * one row per group per batch session, written once at the first LAUNCH and ended once.
 */
public interface LaunchRepository {

    /**
     * One launch. programId / sessionId / batchId: where it runs. sourceProgramId / sourceSessionId: where the group's
     * row is (rts_question_group); differ from programId / sessionId when the group is reused from another session.
     * liveStatus: LIVE or ENDED.
     */
    record Launch(String programId, String sessionId, String batchId, String groupId, String sourceProgramId,
            String sourceSessionId, String rtsCode, String liveStatus, String launchedBy, Instant launchedOn,
            Instant endedOn, String endReason) {
    }

    /** The launch of this group in this batch session; empty when it was never launched. Errors: RTS_TRY_AGAIN. */
    Mono<Launch> findLaunch(String programId, String sessionId, String batchId, String groupId);

    /**
     * Writes the launch only if this group has no row yet in this batch session (INSERT … IF NOT EXISTS): of
     * simultaneous launches, on any pods, exactly one writes. False when a row already existed (the caller reads it).
     * Errors: RTS_TRY_AGAIN.
     */
    Mono<Boolean> insertLaunch(Launch launch);

    /**
     * Ends the launch once: live_status ENDED with who, when, why and how many joined, only while it is still LIVE
     * (lightweight transaction). False when it was already ended. Errors: RTS_TRY_AGAIN.
     */
    Mono<Boolean> endLaunch(String programId, String sessionId, String batchId, String groupId, String endedBy,
            Instant endedOn, String endReason, Integer joinedCount);
}
