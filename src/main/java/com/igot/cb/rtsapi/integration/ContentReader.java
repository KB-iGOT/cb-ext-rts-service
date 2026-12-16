package com.igot.cb.rtsapi.integration;

import com.fasterxml.jackson.databind.JsonNode;
import reactor.core.publisher.Mono;

/**
 * The two light content-service reads behind {@link ProgramClient} (no hierarchy, no mode=edit): published version,
 * or the draft when the content was never published.
 */
public interface ContentReader {

    /**
     * The program's fields the RTS APIs use (result.content). Errors: RTS_NOT_FOUND when there is no such program or
     * it is retired, RTS_TRY_AGAIN when content-service can't be reached or fails.
     */
    Mono<JsonNode> readProgramContent(String programId);

    /**
     * The session's fields the RTS APIs use (result.content); empty when there is no such content. Errors:
     * RTS_TRY_AGAIN when content-service can't be reached or fails.
     */
    Mono<JsonNode> readSessionContent(String sessionId);
}
