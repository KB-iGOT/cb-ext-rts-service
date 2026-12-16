package com.igot.cb.rtsapi.repository;

import java.time.Instant;
import reactor.core.publisher.Mono;

/**
 * Launches of interactions in batch sessions (rts_session_link, key ((program_id, session_id), batch_id, group_id)):
 * one row per group per batch session, kept for good. Who launches and who ends is decided in Redis
 * ({@link LaunchStore}): these writes are plain (no lightweight transaction) and only made by that caller.
 */
public interface LaunchRepository {

    /**
     * One launch. programId / sessionId / batchId: where it runs. sourceProgramId / sourceSessionId: where the group's
     * row is (rts_question_group); differ from programId / sessionId when the group is reused from another session.
     * liveStatus: LIVE or ENDED.
     */
    record LaunchRecord(String programId, String sessionId, String batchId, String groupId, String sourceProgramId,
            String sourceSessionId, String rtsCode, String liveStatus, String launchedBy, Instant launchedOn,
            Instant endedOn, String endReason) {
    }

    /** The launch of this group in this batch session; empty when it was never launched. Errors: RTS_TRY_AGAIN. */
    Mono<LaunchRecord> findLaunch(String programId, String sessionId, String batchId, String groupId);

    /** Writes the launch (plain INSERT), by the caller whose {@link LaunchStore#claim} got true. Errors: TRY_AGAIN. */
    Mono<Void> insertLaunch(LaunchRecord launch);

    /**
     * Records the end: live_status ENDED with who, when, why and how many joined (plain UPDATE), by the caller whose
     * {@link LaunchStore#end} ended it. Errors: RTS_TRY_AGAIN.
     */
    Mono<Void> endLaunch(String programId, String sessionId, String batchId, String groupId, RunEnd end);

    /** How a run ended: who ended it (null when not a person), when, why, and how many had joined. */
    record RunEnd(String endedBy, Instant endedOn, String endReason, Integer joinedCount) {
    }
}
