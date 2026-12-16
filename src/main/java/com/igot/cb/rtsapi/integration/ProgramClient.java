package com.igot.cb.rtsapi.integration;

import reactor.core.publisher.Mono;

/** Reads programs from content-service (content read, published version; no hierarchy, no mode=edit). */
public interface ProgramClient {

    /**
     * The program and, when sessionId is given and the program lists it, that session (its primaryCategory and
     * sessionResources). Errors: RTS_NOT_FOUND if there is no such program, RTS_TRY_AGAIN if content-service can't be
     * reached or fails. A session that isn't the program's is simply absent (findOfflineSession: empty).
     */
    Mono<ProgramView> readProgram(String programId, String sessionId);

    /** The program only (creators, status, batchSettings): no session is read. */
    default Mono<ProgramView> readProgram(String programId) {
        return readProgram(programId, null);
    }
}
