package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.igot.cb.rtsapi.common.Constants;

/**
 * POST /rts/v1/live-interaction/report/respondents body ("Who responded" of one question card). Parsed strictly; the
 * ids of where it ran, the question, and optionally one option (choice questions) or one word (word cloud).
 */
public record ReportRespondentsBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    public record Request(String programId, String batchId, String sessionId,
            @JsonProperty(Constants.KEY_GROUP_ID) String groupId, String questionId, String optionId, String word) {
    }
}
