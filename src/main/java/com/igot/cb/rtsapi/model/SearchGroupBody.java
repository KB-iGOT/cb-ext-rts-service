package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * POST /rts/v1/question-group/search body (#6 library search). Parsed strictly like {@link CreateGroupBody}: unknown
 * fields (also inside filters) are rejected, and numbers must be JSON integers.
 */
public record SearchGroupBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    /**
     * programId: that program's interactions; left out = the caller's own interactions in all their programs.
     * page: 0-based, default 0. limit: items per page, default rtsapi.search.default-limit.
     */
    public record Request(String programId, Filters filters, Integer page, Integer limit) {
    }

    /**
     * createdBy: a user id = only that user's interactions; left out = all interactions of the program. sessionId:
     * only that session's. batchId: that batch's interactions (Program Coordinators / trainers); left out = the
     * Content Creators' program-level interactions. sessionId and batchId need programId.
     */
    public record Filters(String createdBy, String sessionId, String batchId) {
    }
}
