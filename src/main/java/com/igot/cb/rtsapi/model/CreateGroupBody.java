package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

/**
 * POST /rts/v1/question-group body. Parsed strictly: any field not declared here (at any level) is rejected, so a
 * caller can't set server-owned values such as createdBy, status or questionId. id / ver / ts / params are the
 * optional platform request envelope fields and are ignored.
 */
public record CreateGroupBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    /** batchId: only for a Program Coordinator creating an interaction for a batch (not available yet). */
    public record Request(String programId, String sessionId, String batchId, String title, String description,
            List<Question> questions) {
    }

    /**
     * maxChars: TEXT / WORD_CLOUD only. correctOptionIds: GRADED choice questions only. questionImageUrl: optional URL
     * from the existing S3 upload.
     */
    public record Question(String type, String mode, String text, String questionImageUrl, List<Option> options,
            List<String> correctOptionIds, Integer maxChars) {
    }

    /** imageUrl: optional URL from the existing S3 upload. */
    public record Option(String id, String text, String imageUrl) {
    }
}
