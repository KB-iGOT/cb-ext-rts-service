package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.repository.LaunchRepository.LaunchRecord;
import java.time.Duration;
import java.time.Instant;
import reactor.core.publisher.Mono;

/**
 * The launches in Redis, the first place a launch is written and read: one key per interaction per batch session.
 * Redis runs one command at a time, so of simultaneous LAUNCH calls on any pods exactly one {@link #claim} gets true;
 * that caller then writes rts_session_link (Cassandra keeps the launch for good, without a lightweight transaction).
 */
public interface LaunchStore {

    /** What {@link #end} did. */
    enum EndResult {
        /** It was LIVE and is now ENDED (record the end in Cassandra). */
        ENDED,
        /** It was already ended (nothing to record). */
        ALREADY_ENDED,
        /** No launch in Redis (expired or lost): record the end in Cassandra anyway. */
        NOT_FOUND
    }

    /**
     * Writes the launch only if this interaction has none yet in this batch session (SET NX, with ttl). True: this
     * caller launched it. False: it was already launched (read it with {@link #find}). Errors: RTS_TRY_AGAIN.
     */
    Mono<Boolean> claim(LaunchRecord launch, Duration ttl);

    /** The launch in Redis; empty when there is none (or Redis can't be read: the caller falls back to Cassandra). */
    Mono<LaunchRecord> find(String programId, String sessionId, String batchId, String groupId);

    /**
     * Takes back a claim whose Cassandra write failed, so the next LAUNCH starts again rather than finding a launch
     * that Cassandra never got. Errors are logged, not returned.
     */
    Mono<Void> remove(String programId, String sessionId, String batchId, String groupId);

    /** Ends the launch once (LIVE to ENDED, with who, when and why). Errors: RTS_TRY_AGAIN. */
    Mono<EndResult> end(String programId, String sessionId, String batchId, String groupId, String endedBy,
            Instant endedOn, String endReason);
}
