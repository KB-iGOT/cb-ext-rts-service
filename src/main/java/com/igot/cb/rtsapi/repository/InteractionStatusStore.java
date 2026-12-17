package com.igot.cb.rtsapi.repository;

import java.time.Instant;
import reactor.core.publisher.Mono;

/**
 * The status (ACTIVE, LOCKED, DELETED) and version (updated_on) of each live interaction, decided in the RTS session
 * Redis in one atomic step, so that of simultaneous saves, deletes and first launches exactly one gets through. The
 * caller whose change got true then writes rts_question_group with a plain write (no lightweight transaction). An
 * interaction not in Redis yet is taken as ACTIVE at the version the caller read.
 */
public interface InteractionStatusStore {

    /** Save: still ACTIVE and at seenVersion, then newVersion. False: edited meanwhile, locked or deleted. */
    Mono<Boolean> claimVersion(String groupId, Instant seenVersion, Instant newVersion);

    /** Delete: ACTIVE, then DELETED. False: already deleted or locked. */
    Mono<Boolean> markDeleted(String groupId);

    /**
     * First launch: still ACTIVE and at seenVersion (null: not checked), then LOCKED; already LOCKED is also true.
     * False: deleted, or edited after the caller read it.
     */
    Mono<Boolean> lock(String groupId, Instant seenVersion);

    /**
     * Drops the interaction's status after its Cassandra write failed, so the next change is seeded again from what
     * Cassandra holds. Errors are logged, not returned.
     */
    Mono<Void> forget(String groupId);
}
