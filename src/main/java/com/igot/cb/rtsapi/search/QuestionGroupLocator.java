package com.igot.cb.rtsapi.search;

import reactor.core.publisher.Mono;

/**
 * Where an interaction lives, by its id alone (ids are unique across programs): used when a session links an
 * interaction of another program without saying which. The answer comes from the library index, so callers confirm it
 * against Cassandra.
 */
public interface QuestionGroupLocator {

    /** programId / sessionId of the interaction's own row. */
    record Location(String programId, String sessionId) {
    }

    /** The interaction's location; empty when the index has no such document. Errors: RTS_TRY_AGAIN. */
    Mono<Location> locate(String groupId);
}
