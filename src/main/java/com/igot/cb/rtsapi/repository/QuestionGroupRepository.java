package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.common.Constants;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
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
    record InteractionChange(String programId, String sessionId, String groupId, String title, String description,
            String updatedBy, Instant updatedOn) {
    }

    /** A stored rts_question_group row, as read back. */
    record StoredInteraction(String programId, String sessionId, String groupId, String batchId, String title,
            String description, String sourceGroupId, String status, String createdBy, Instant createdOn,
            String updatedBy, Instant updatedOn) {
    }

    /**
     * A stored rts_question row, as read back (in question_id = creation order). updatedOn: the version of the group
     * save that wrote it (see {@link #currentQuestions}).
     */
    record StoredQuestion(UUID questionId, String type, String mode, String body, Integer maxChars, String status,
            Instant updatedOn) {

        /** A row whose save version is not known (treated as one set; see currentQuestions). */
        public StoredQuestion(UUID questionId, String type, String mode, String body, Integer maxChars, String status) {
            this(questionId, type, mode, body, maxChars, status, null);
        }
    }

    /**
     * The interaction's current questions: the ACTIVE ones written by the save that set the group's updated_on (each
     * save writes its questions with the group's new updated_on). Questions left ACTIVE by an older save (written
     * before this guard existed, or by a save that stopped half way) are hidden. If none matches (the group row was
     * saved but writing its questions failed), the newest set is shown, so an interaction never looks empty.
     */
    static List<StoredQuestion> currentQuestions(Instant groupUpdatedOn, List<StoredQuestion> all) {
        List<StoredQuestion> active = all.stream().filter(q -> Constants.STATUS_ACTIVE.equals(q.status())).toList();
        List<StoredQuestion> same = groupUpdatedOn == null ? List.of()
                : active.stream().filter(q -> groupUpdatedOn.equals(q.updatedOn())).toList();
        if (!same.isEmpty()) {
            return same;
        }
        Instant newest = active.stream().map(StoredQuestion::updatedOn).filter(Objects::nonNull)
                .max(Instant::compareTo).orElse(null);
        return active.stream().filter(q -> Objects.equals(newest, q.updatedOn())).toList();
    }

    /** Writes the group and all its questions together (one logged batch). Errors: RTS_TRY_AGAIN. */
    Mono<Void> create(GroupRow group, List<QuestionRow> questions);

    /** The group with this full key (whatever its status); empty when there is none. Errors: RTS_TRY_AGAIN. */
    Mono<StoredInteraction> findGroup(String programId, String sessionId, String groupId);

    /**
     * The group with this id anywhere in the program (whatever its status, in whichever session holds it); empty when
     * the program has none. For callers that know where a group runs but not which session's row holds it (a group
     * reused from another session). Errors: RTS_TRY_AGAIN.
     */
    Mono<StoredInteraction> findGroupInProgram(String programId, String groupId);

    /** The group's questions in creation order (all statuses; the caller filters). Errors: RTS_TRY_AGAIN. */
    Flux<StoredQuestion> findQuestions(String programId, String groupId);

    /** The group's current questions ({@link #currentQuestions}), in creation order. Errors: RTS_TRY_AGAIN. */
    default Mono<List<StoredQuestion>> findCurrentQuestions(StoredInteraction group) {
        return findQuestions(group.programId(), group.groupId()).collectList()
                .map(all -> currentQuestions(group.updatedOn(), all));
    }

    /**
     * #3 Update, safe when several saves of one interaction arrive at once (on any pods). First the group row, only if
     * it is still ACTIVE and its updated_on is still expectedUpdatedOn (decided in Redis, InteractionStatusStore): of
     * simultaneous saves of the same version exactly one gets through. Only that one then writes the questions, in one
     * logged batch of the group's question partition: the ACTIVE ones marked DELETED, the new ones ACTIVE with the new
     * updated_on. False (nothing written) when the row had changed or was deleted. Errors: RTS_TRY_AGAIN.
     */
    Mono<Boolean> update(InteractionChange change, Instant expectedUpdatedOn, List<QuestionRow> questions);

    /**
     * #3a Partial update, with the same guard as {@link #update}: the group row first (still ACTIVE and still
     * expectedUpdatedOn, decided in Redis), then only the save that won writes the questions in one logged batch
     * of the group's question partition: edited rows changed in place (same question_id), kept rows re-stamped with the
     * new updated_on (so they stay current), added rows inserted, and every other ACTIVE row marked DELETED. False
     * (nothing written) when the row had changed or was deleted. Errors: RTS_TRY_AGAIN.
     *
     * @param edited questions changed in place (existing ids)
     * @param kept existing questions left as they are
     * @param added new questions (new ids)
     */
    Mono<Boolean> patch(InteractionChange change, Instant expectedUpdatedOn, List<QuestionRow> edited, List<UUID> kept,
            List<QuestionRow> added);

    /**
     * #4 Delete (soft): status DELETED on the group row, only if it is still ACTIVE (decided in Redis);
     * questions and past results stay. False when it was already deleted. Errors: RTS_TRY_AGAIN.
     */
    Mono<Boolean> markDeleted(String programId, String sessionId, String groupId, String deletedBy, Instant deletedOn);

    /**
     * First launch: status LOCKED on the group row, only if it is still ACTIVE and still at the version the launch read
     * (updated_on = expectedUpdatedOn; decided in Redis), so an update that claimed a newer version first
     * makes the lock fail instead of changing questions after it. updated_on is not touched (it versions the
     * questions; see currentQuestions). Already LOCKED by another launch: true. False when DELETED or edited
     * meanwhile: the caller reads the row again. expectedUpdatedOn null: status only. Errors: RTS_TRY_AGAIN.
     */
    Mono<Boolean> lock(String programId, String sessionId, String groupId, Instant expectedUpdatedOn);

    /** ACTIVE interactions this batch has added to this session (rts_question_group rows with this batch_id). */
    Mono<Long> countActiveBatchGroups(String programId, String sessionId, String batchId);

    /** True when the group has been launched in any batch of this session (a rts_session_link row exists). */
    Mono<Boolean> isLaunched(String programId, String sessionId, String groupId);
}
