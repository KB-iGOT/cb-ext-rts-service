package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.igot.cb.rtsapi.common.Constants;

/**
 * POST /rts/v1/question-group/copy body (#5 Copy). Parsed strictly like {@link CreateGroupBody}: unknown fields (also
 * inside target) are rejected, so a caller can't set server-owned values such as createdBy, status or questionId.
 */
public record CopyGroupBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    /**
     * programId, sessionId, rtsQuestionGroupId: the interaction to copy (sessionId as returned by #6 search). target: where the
     * copy goes. title: optional; without it the copy is named "source title (Copy)".
     */
    public record Request(String programId, String sessionId,
            @JsonProperty(Constants.KEY_GROUP_ID) String groupId, Target target, String title) {
    }

    /**
     * programId: the source's program, or another program the caller is a content creator of (then the source must be
     * the caller's own interaction). batchId: set when a coordinator copies for a batch (not yet).
     */
    public record Target(String programId, String sessionId, String batchId) {
    }
}
