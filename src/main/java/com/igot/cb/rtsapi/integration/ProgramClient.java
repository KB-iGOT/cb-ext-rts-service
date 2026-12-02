package com.igot.cb.rtsapi.integration;

import reactor.core.publisher.Mono;

/** Reads programs from content-service. */
public interface ProgramClient {

    /**
     * The draft (edit-mode) hierarchy of the program. Errors: RTS_NOT_FOUND if there is no such program,
     * RTS_TRY_AGAIN if content-service can't be reached or fails.
     */
    Mono<ProgramView> readDraftHierarchy(String programId);
}
