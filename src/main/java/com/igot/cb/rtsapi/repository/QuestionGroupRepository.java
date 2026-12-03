package com.igot.cb.rtsapi.repository;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import reactor.core.publisher.Mono;

/** Question groups and their questions (tables rts_question_group, rts_question). */
public interface QuestionGroupRepository {

    /**
     * A row of rts_question_group (key: program_id, then session_id, group_id). batchId: null for a Content Creator's
     * interaction, the batch id for a Program Coordinator's.
     */
    record GroupRow(String programId, String sessionId, String groupId, String batchId, String title,
            String description, String sourceGroupId, String status, String createdBy, Instant createdOn) {
    }

    /** A row of rts_question; body is the JSON {text, questionImageUrl, options, correctOptionIds}. */
    record QuestionRow(UUID questionId, String type, String mode, String body, Integer maxChars) {
    }

    /** Writes the group and all its questions together (one logged batch). Errors: RTS_TRY_AGAIN. */
    Mono<Void> create(GroupRow group, List<QuestionRow> questions);
}
