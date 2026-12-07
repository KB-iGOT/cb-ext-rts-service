package com.igot.cb.rtsapi.repository;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Question groups and their questions (tables rts_question_group, rts_question; launches in rts_session_link). */
public interface QuestionGroupRepository {

    /**
     * A row of rts_question_group to write (key: program_id, then session_id, group_id). batchId: null for a Content
     * Creator's interaction, the batch id for a Program Coordinator's.
     */
    record GroupRow(String programId, String sessionId, String groupId, String batchId, String title,
            String description, String sourceGroupId, String status, String createdBy, Instant createdOn) {
    }

    /** A row of rts_question to write; body is the JSON {text, questionImageUrl, options, correctOptionIds}. */
    record QuestionRow(UUID questionId, String type, String mode, String body, Integer maxChars) {
    }

    /**
     * A #3 Update of an interaction's row: new title / description (null clears it) and who changed it when (also the
     * new version).
     */
    record GroupChange(String programId, String sessionId, String groupId, String title, String description,
            String updatedBy, Instant updatedOn) {
    }

    /** A stored rts_question_group row, as read back. */
    record StoredGroup(String programId, String sessionId, String groupId, String batchId, String title,
            String description, String sourceGroupId, String status, String createdBy, Instant createdOn,
            String updatedBy, Instant updatedOn) {
    }

    /** A stored rts_question row, as read back (in question_id = creation order). */
    record StoredQuestion(UUID questionId, String type, String mode, String body, Integer maxChars, String status) {
    }

    /** Writes the group and all its questions together (one logged batch). Errors: RTS_TRY_AGAIN. */
    Mono<Void> create(GroupRow group, List<QuestionRow> questions);

    /** The group with this full key (whatever its status); empty when there is none. Errors: RTS_TRY_AGAIN. */
    Mono<StoredGroup> findGroup(String programId, String sessionId, String groupId);

    /** The group's questions in creation order (all statuses; the caller filters). Errors: RTS_TRY_AGAIN. */
    Flux<StoredQuestion> findQuestions(String programId, String groupId);

    /**
     * #3 Update, in one logged batch (applied completely or not at all): the group row, the replaced questions marked
     * DELETED and the new questions written ACTIVE. Errors: RTS_TRY_AGAIN.
     */
    Mono<Void> update(GroupChange change, List<UUID> replacedQuestionIds, List<QuestionRow> questions);

    /** #4 Delete (soft): status DELETED on the group row; questions and past results stay. Errors: RTS_TRY_AGAIN. */
    Mono<Void> markDeleted(String programId, String sessionId, String groupId, String deletedBy, Instant deletedOn);

    /** ACTIVE interactions this batch has added to this session (rts_question_group rows with this batch_id). */
    Mono<Long> countActiveBatchGroups(String programId, String sessionId, String batchId);

    /** True when the group has been launched in any batch of this session (a rts_session_link row exists). */
    Mono<Boolean> isLaunched(String programId, String sessionId, String groupId);
}
