package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

/**
 * PUT /rts/v1/program/{programId}/question-group/{groupId} body (#3 Update, full question list). Parsed strictly like
 * {@link CreateGroupBody}: unknown fields are rejected, so questionId, status or createdBy can't be set by a caller.
 * programId and groupId come from the path; sessionId and updatedOn (from the last read) from the body.
 */
public record UpdateGroupBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    /** questions: the complete new list; it replaces the current questions (new questionIds are returned). */
    public record Request(String sessionId, String updatedOn, String title, String description,
            List<CreateGroupBody.Question> questions) {
    }
}
