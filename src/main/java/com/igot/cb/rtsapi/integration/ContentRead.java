package com.igot.cb.rtsapi.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.igot.cb.rtsapi.common.Constants;
import reactor.core.publisher.Mono;

/**
 * Builds a {@link ProgramView} from the program read and, when asked, the read of one of its sessions: the session is
 * put under the program's children only when the program lists it in childNodes, so the view answers the same as
 * the full hierarchy did for that session (findOfflineSession, findSessionResource).
 */
final class ContentRead {

    private ContentRead() {
    }

    static Mono<ProgramView> readProgram(ContentReader contentReader, ObjectMapper objectMapper,
            String programId, String sessionId) {
        return contentReader.readProgramContent(programId).flatMap(program ->
                sessionId == null || !isSessionInProgram(program, sessionId)
                        ? Mono.just(ProgramView.of(program, objectMapper))
                        : contentReader.readSessionContent(sessionId)
                                .map(session -> ProgramView.of(withSession(program, session), objectMapper))
                                .defaultIfEmpty(ProgramView.of(program, objectMapper)));
    }

    /** True when sessionId is one of the program's childNodes (every node under the program, at any depth). */
    static boolean isSessionInProgram(JsonNode program, String sessionId) {
        JsonNode childIds = program.get(Constants.CONTENT_CHILD_NODES);
        if (childIds == null || !childIds.isArray()) {
            return false;
        }
        for (JsonNode childId : childIds) {
            if (sessionId.equals(childId.asText())) {
                return true;
            }
        }
        return false;
    }

    private static JsonNode withSession(JsonNode program, JsonNode session) {
        ObjectNode programWithSession = program.deepCopy();
        programWithSession.putArray(Constants.CONTENT_CHILDREN).add(session);
        return programWithSession;
    }
}
