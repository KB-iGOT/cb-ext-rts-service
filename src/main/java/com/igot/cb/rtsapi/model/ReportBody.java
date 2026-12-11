package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.igot.cb.rtsapi.common.Constants;

/**
 * POST /rts/v1/live-interaction/report body (download one CSV). Parsed strictly like {@link ReadGroupBody}: unknown
 * fields are rejected. The ids are those of where the interaction ran (the batch session), as in the connect API;
 * reportType: RESPONDENTS or QUESTION_RESULTS.
 */
public record ReportBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    public record Request(String programId, String batchId, String sessionId,
            @JsonProperty(Constants.KEY_GROUP_ID) String groupId, String reportType) {
    }
}
