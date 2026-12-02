package com.igot.cb.rtsapi.model;

import java.util.List;

/**
 * A question group that passed validation, with trimmed text and defaults applied. Only built by
 * QuestionGroupValidator. batchId: null for a Content Creator's (program-level) interaction.
 */
public record NewGroup(String programId, String sessionId, String batchId, String title, String description,
        List<NewQuestion> questions) {

    /** mode: GRADED / POLL for choice types, null otherwise. correctOptionIds: empty unless GRADED. */
    public record NewQuestion(QuestionType type, String mode, String text, String imageUrl, List<Option> options,
            List<String> correctOptionIds, Integer maxChars) {
    }

    public record Option(String id, String text, String imageUrl) {
    }
}
