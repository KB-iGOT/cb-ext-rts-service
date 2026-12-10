package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.igot.cb.rtsapi.common.Constants;

/**
 * POST /rts/v1/question-group/read body (#2 Read). Parsed strictly like {@link CreateGroupBody}: unknown fields are
 * rejected. programId, sessionId, rtsQuestionGroupId: the interaction to read (sessionId as returned by #6 search).
 */
public record ReadGroupBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    /** batchId: optional, the batch whose metadata links the interaction when it is used from elsewhere. */
    public record Request(String programId, String sessionId, String batchId,
            @JsonProperty(Constants.KEY_GROUP_ID) String groupId) {
    }
}
