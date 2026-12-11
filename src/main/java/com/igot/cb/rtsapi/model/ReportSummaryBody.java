package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.igot.cb.rtsapi.common.Constants;

/** POST /rts/v1/live-interaction/report/summary body (Reports tab). Parsed strictly; the ids of where it ran. */
public record ReportSummaryBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    public record Request(String programId, String batchId, String sessionId,
            @JsonProperty(Constants.KEY_GROUP_ID) String groupId) {
    }
}
