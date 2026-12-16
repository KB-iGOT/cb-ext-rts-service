package com.igot.cb.rtsapi.support;

import com.fasterxml.jackson.databind.JsonNode;
import com.igot.cb.rtsapi.common.Constants;
import java.util.Optional;

/**
 * Reads the resource entries the portal writes when an interaction is added to a session: the program's
 * sessionResources (Content Creator) and a batch's batch_attributes.sessionDetails_v2[].resources (Program Coordinator).
 * An entry names the interaction (rtsQuestionGroupId, or the older groupId / identifier) and, when it was linked from
 * another session or program, where it lives (sourceProgramId, sourceSessionId). Lists are read up to
 * Constants.MAX_METADATA_ENTRIES entries.
 */
public final class SessionResources {

    private SessionResources() {
    }

    /**
     * An entry for the interaction. sourceProgramId / sourceSessionId: where it lives, null when the entry doesn't say
     * (an interaction of this session, or an entry written before the portal stored them).
     */
    public record SessionResourceLink(String sourceProgramId, String sourceSessionId) {

        public boolean hasSource() {
            return sourceProgramId != null && sourceSessionId != null;
        }
    }

    /** The entry for groupId in a resources list (an array), if there is one. */
    public static Optional<SessionResourceLink> find(JsonNode resources, String groupId) {
        if (resources == null || !resources.isArray() || groupId == null) {
            return Optional.empty();
        }
        int seen = 0;
        for (JsonNode entry : resources) {
            if (seen++ >= Constants.MAX_METADATA_ENTRIES) {
                break;
            }
            if (names(entry, groupId)) {
                return Optional.of(new SessionResourceLink(text(entry, Constants.RESOURCE_SOURCE_PROGRAM_ID),
                        text(entry, Constants.RESOURCE_SOURCE_SESSION_ID)));
            }
        }
        return Optional.empty();
    }

    /** The entry for groupId under sessionId in a batch's batch_attributes (sessionDetails_v2), if there is one. */
    public static Optional<SessionResourceLink> findInBatch(JsonNode batchAttributes, String sessionId,
            String groupId) {
        if (batchAttributes == null || sessionId == null) {
            return Optional.empty();
        }
        JsonNode sessions = batchAttributes.get(Constants.BATCH_SESSION_DETAILS_V2);
        if (sessions == null || !sessions.isArray()) {
            return Optional.empty();
        }
        int seen = 0;
        for (JsonNode session : sessions) {
            if (seen++ >= Constants.MAX_METADATA_ENTRIES) {
                break;
            }
            if (sessionId.equals(text(session, Constants.KEY_SESSION_ID))) {
                return find(session.get(Constants.BATCH_SESSION_RESOURCES), groupId);
            }
        }
        return Optional.empty();
    }

    private static boolean names(JsonNode entry, String groupId) {
        for (String key : Constants.RESOURCE_GROUP_ID_KEYS) {
            if (groupId.equals(text(entry, key))) {
                return true;
            }
        }
        return false;
    }

    /** A non-blank text value, else null. */
    private static String text(JsonNode node, String field) {
        JsonNode v = node == null ? null : node.get(field);
        if (v == null || !v.isTextual()) {
            return null;
        }
        String s = v.asText().strip();
        return s.isEmpty() ? null : s;
    }
}
