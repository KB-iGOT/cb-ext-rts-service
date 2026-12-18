package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.cassandra.CassandraOperation.TableRecord;
import com.igot.cb.rtsapi.cassandra.CassandraOperation.TableUpdate;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import java.util.Objects;

/**
 * Question groups and their questions in Cassandra, through {@link CassandraOperation} (column → value maps, same
 * style as the other iGOT services; non-blocking). Keyspace from rtsapi.cassandra.keyspace.
 */
@Component
public class QuestionGroupRepositoryImpl {

    /**
     * A row of rts_question_group to write (key: program_id, then session_id, group_id). batchId: null for a Content
     * Creator's interaction, the batch id for a Program Coordinator's.
     */
    public record GroupRow(String programId, String sessionId, String groupId, String batchId, String title,
            String description, String sourceGroupId, String status, String createdBy, Instant createdOn) {
    }

    /** A row of rts_question to write; body is the JSON {text, questionImageUrl, options, correctOptionIds}. */
    public record QuestionRow(UUID questionId, String type, String mode, String body, Integer maxChars) {
    }

    /**
     * A #3 Update of an interaction's row: new title / description (null clears it) and who changed it when (also the
     * new version).
     */
    public record InteractionChange(String programId, String sessionId, String groupId, String title, String description,
            String updatedBy, Instant updatedOn) {
    }

    /** A stored rts_question_group row, as read back. */
    public record StoredInteraction(String programId, String sessionId, String groupId, String batchId, String title,
            String description, String sourceGroupId, String status, String createdBy, Instant createdOn,
            String updatedBy, Instant updatedOn) {
    }

    /**
     * A stored rts_question row, as read back (in question_id = creation order). updatedOn: the version of the group
     * save that wrote it (see {@link #currentQuestions}).
     */
    public record StoredQuestion(UUID questionId, String type, String mode, String body, Integer maxChars, String status,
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
    public static List<StoredQuestion> currentQuestions(Instant groupUpdatedOn, List<StoredQuestion> all) {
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

    /** The group's current questions ({@link #currentQuestions}), in creation order. Errors: RTS_TRY_AGAIN. */
    public Mono<List<StoredQuestion>> findCurrentQuestions(StoredInteraction group) {
        return findQuestions(group.programId(), group.groupId()).collectList()
                .map(all -> currentQuestions(group.updatedOn(), all));
    }

    /** Columns read for a group's questions; updated_on = the save that wrote them (see currentQuestions). */
    static final List<String> QUESTION_FIELDS = List.of(Constants.QUESTION_ID, Constants.TYPE, Constants.MODE,
            Constants.BODY, Constants.MAX_CHARS, Constants.STATUS, Constants.UPDATED_ON);
    /** Columns read to count a batch's interactions in a session. */
    static final List<String> BATCH_COUNT_FIELDS = List.of(Constants.BATCH_ID, Constants.STATUS);
    /** Columns read to find which session of a program holds a group. */
    static final List<String> GROUP_KEY_FIELDS = List.of(Constants.SESSION_ID, Constants.GROUP_ID);

    private final CassandraOperation cassandra;
    /** Status and version of each interaction, decided in Redis (no lightweight transaction in Cassandra). */
    private final QuestionGroupChangeGuardImpl changeGuard;
    private final String keyspace;

    public QuestionGroupRepositoryImpl(CassandraOperation cassandra, RtsApiSettings settings,
            QuestionGroupChangeGuardImpl changeGuard) {
        this.cassandra = cassandra;
        this.keyspace = settings.cassandra().keyspace();
        this.changeGuard = changeGuard;
    }

    public Mono<Void> create(GroupRow g, List<QuestionRow> questions) {
        // questions and group in one logged batch: Cassandra applies all of it or none (at most 10 + 1 rows)
        List<TableRecord> rows = new ArrayList<>();
        for (QuestionRow q : questions) {
            rows.add(new TableRecord(keyspace, Constants.TABLE_RTS_QUESTION,
                    questionRow(g.programId(), g.groupId(), q, g.status(), g.createdBy(), g.createdOn())));
        }
        rows.add(new TableRecord(keyspace, Constants.TABLE_RTS_QUESTION_GROUP, groupRow(g)));
        return cassandra.insertRecords(rows);
    }

    public Mono<StoredInteraction> findGroup(String programId, String sessionId, String groupId) {
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_QUESTION_GROUP,
                        groupKey(programId, sessionId, groupId), null, 1)
                .next()
                .map(QuestionGroupRepositoryImpl::toGroup);
    }

    public Mono<StoredInteraction> findGroupInProgram(String programId, String groupId) {
        // the program partition, key columns only (one small row per interaction of the program), then the full row
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_QUESTION_GROUP,
                        Map.of(Constants.PROGRAM_ID, programId), GROUP_KEY_FIELDS, null)
                .filter(r -> groupId.equals(r.get(Constants.GROUP_ID)))
                .next()
                .flatMap(r -> findGroup(programId, (String) r.get(Constants.SESSION_ID), groupId));
    }

    public Flux<StoredQuestion> findQuestions(String programId, String groupId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.GROUP_ID, groupId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_QUESTION, key, QUESTION_FIELDS, null)
                .map(QuestionGroupRepositoryImpl::toQuestion);
    }

    public Mono<Boolean> update(InteractionChange c, Instant expectedUpdatedOn, List<QuestionRow> questions) {
        return claimVersion(c, expectedUpdatedOn)
                .flatMap(applied -> !applied ? Mono.just(false)
                        // 2. only the save that won writes the questions
                        : findQuestions(c.programId(), c.groupId())
                                .filter(q -> Constants.STATUS_ACTIVE.equals(q.status()))
                                .map(StoredQuestion::questionId)
                                .collectList()
                                .flatMap(old -> replaceQuestions(c, old, questions))
                                .thenReturn(true));
    }

    public Mono<Boolean> patch(InteractionChange c, Instant expectedUpdatedOn, List<QuestionRow> edited,
            List<UUID> kept,
            List<QuestionRow> added) {
        return claimVersion(c, expectedUpdatedOn)
                .flatMap(applied -> !applied ? Mono.just(false)
                        // only the save that won writes the questions
                        : findQuestions(c.programId(), c.groupId())
                                .filter(q -> Constants.STATUS_ACTIVE.equals(q.status()))
                                .map(StoredQuestion::questionId)
                                .collectList()
                                .flatMap(active -> patchQuestions(c, active, edited, kept, added))
                                .thenReturn(true));
    }

    /**
     * Claims the new version in Redis ({@link QuestionGroupChangeGuardImpl#claimVersion}: still ACTIVE and at
     * expectedUpdatedOn), then writes it on the group row with a plain UPDATE: title, description, updated_by,
     * updated_on. No lightweight transaction.
     */
    private Mono<Boolean> claimVersion(InteractionChange c, Instant expectedUpdatedOn) {
        Map<String, Object> group = new LinkedHashMap<>();
        group.put(Constants.TITLE, c.title());
        group.put(Constants.DESCRIPTION, c.description());
        group.put(Constants.UPDATED_BY, c.updatedBy());
        group.put(Constants.UPDATED_ON, c.updatedOn());
        return changeGuard.claimVersion(c.groupId(), expectedUpdatedOn, c.updatedOn())
                .flatMap(claimed -> Boolean.TRUE.equals(claimed)
                        ? written(c.groupId(), cassandra.updateRecord(keyspace, Constants.TABLE_RTS_QUESTION_GROUP,
                                group, groupKey(c.programId(), c.sessionId(), c.groupId())))
                        : Mono.just(false));
    }

    /**
     * The plain write that follows a change decided in Redis: true when written; when it fails the status is dropped
     * from Redis (seeded again from Cassandra next time) and the error is passed on.
     */
    private Mono<Boolean> written(String groupId, Mono<?> write) {
        return write.then(Mono.just(true))
                .onErrorResume(e -> changeGuard.forget(groupId).then(Mono.error(e)));
    }

    /**
     * One logged batch in the group's question partition: edited rows in place (content, updated_by, updated_on),
     * kept rows re-stamped (updated_on only), added rows inserted, every other ACTIVE row DELETED. created_by /
     * created_on of existing rows are not touched.
     */
    private Mono<Void> patchQuestions(InteractionChange c, List<UUID> active, List<QuestionRow> edited, List<UUID> kept,
            List<QuestionRow> added) {
        List<TableUpdate> updates = new ArrayList<>();
        java.util.Set<UUID> stay = new java.util.HashSet<>(kept);
        for (QuestionRow q : edited) {
            stay.add(q.questionId());
            Map<String, Object> m = new LinkedHashMap<>();
            m.put(Constants.TYPE, q.type());
            m.put(Constants.MODE, q.mode());
            m.put(Constants.BODY, q.body());
            m.put(Constants.MAX_CHARS, q.maxChars());
            m.put(Constants.STATUS, Constants.STATUS_ACTIVE);
            m.put(Constants.UPDATED_BY, c.updatedBy());
            m.put(Constants.UPDATED_ON, c.updatedOn());
            updates.add(new TableUpdate(keyspace, Constants.TABLE_RTS_QUESTION, m,
                    questionKey(c.programId(), c.groupId(), q.questionId())));
        }
        for (UUID id : kept) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put(Constants.UPDATED_ON, c.updatedOn());
            updates.add(new TableUpdate(keyspace, Constants.TABLE_RTS_QUESTION, m,
                    questionKey(c.programId(), c.groupId(), id)));
        }
        for (UUID id : active) {
            if (!stay.contains(id)) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put(Constants.STATUS, Constants.STATUS_DELETED);
                m.put(Constants.UPDATED_BY, c.updatedBy());
                m.put(Constants.UPDATED_ON, c.updatedOn());
                updates.add(new TableUpdate(keyspace, Constants.TABLE_RTS_QUESTION, m,
                        questionKey(c.programId(), c.groupId(), id)));
            }
        }
        List<TableRecord> inserts = new ArrayList<>();
        for (QuestionRow q : added) {
            inserts.add(new TableRecord(keyspace, Constants.TABLE_RTS_QUESTION, questionRow(c.programId(),
                    c.groupId(), q, Constants.STATUS_ACTIVE, c.updatedBy(), c.updatedOn())));
        }
        return cassandra.updateAndInsertRecords(updates, inserts);
    }

    private static Map<String, Object> questionKey(String programId, String groupId, UUID questionId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.GROUP_ID, groupId);
        key.put(Constants.QUESTION_ID, questionId);
        return key;
    }

    /**
     * One logged batch, all in the group's question partition (program_id, group_id): applied completely or not at
     * all, and isolated, so a reader sees either the old set or the new one.
     */
    private Mono<Void> replaceQuestions(InteractionChange c, List<UUID> retiredIds, List<QuestionRow> questions) {
        List<TableUpdate> updates = new ArrayList<>();
        for (UUID id : retiredIds) {
            Map<String, Object> retired = new LinkedHashMap<>();
            retired.put(Constants.STATUS, Constants.STATUS_DELETED);
            retired.put(Constants.UPDATED_BY, c.updatedBy());
            retired.put(Constants.UPDATED_ON, c.updatedOn());
            Map<String, Object> key = new LinkedHashMap<>();
            key.put(Constants.PROGRAM_ID, c.programId());
            key.put(Constants.GROUP_ID, c.groupId());
            key.put(Constants.QUESTION_ID, id);
            updates.add(new TableUpdate(keyspace, Constants.TABLE_RTS_QUESTION, retired, key));
        }
        List<TableRecord> inserts = new ArrayList<>();
        for (QuestionRow q : questions) {
            inserts.add(new TableRecord(keyspace, Constants.TABLE_RTS_QUESTION, questionRow(c.programId(),
                    c.groupId(), q, Constants.STATUS_ACTIVE, c.updatedBy(), c.updatedOn())));
        }
        return updates.isEmpty() && inserts.isEmpty() ? Mono.empty()
                : cassandra.updateAndInsertRecords(updates, inserts);
    }

    public Mono<Boolean> markDeleted(String programId, String sessionId, String groupId, String deletedBy,
            Instant deletedOn) {
        Map<String, Object> set = new LinkedHashMap<>();
        set.put(Constants.STATUS, Constants.STATUS_DELETED);
        set.put(Constants.UPDATED_BY, deletedBy);
        set.put(Constants.UPDATED_ON, deletedOn);
        return changeGuard.markDeleted(groupId)
                .flatMap(changed -> Boolean.TRUE.equals(changed)
                        ? written(groupId, cassandra.updateRecord(keyspace, Constants.TABLE_RTS_QUESTION_GROUP, set,
                                groupKey(programId, sessionId, groupId)))
                        : Mono.just(false));
    }

    public Mono<Boolean> lock(String programId, String sessionId, String groupId, Instant expectedUpdatedOn) {
        return changeGuard.lock(groupId, expectedUpdatedOn)
                .flatMap(locked -> Boolean.TRUE.equals(locked)
                        ? written(groupId, cassandra.updateRecord(keyspace, Constants.TABLE_RTS_QUESTION_GROUP,
                                Map.of(Constants.STATUS, Constants.STATUS_LOCKED),
                                groupKey(programId, sessionId, groupId)))
                        : Mono.just(false));
    }

    private static Map<String, Object> groupKey(String programId, String sessionId, String groupId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.SESSION_ID, sessionId);
        key.put(Constants.GROUP_ID, groupId);
        return key;
    }

    public Mono<Long> countActiveBatchGroups(String programId, String sessionId, String batchId) {
        // one slice of the program partition (program, session): the session's interactions, CC and batch; small.
        // batch_id is a plain column (no schema change), so it is filtered here, not in the query.
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.SESSION_ID, sessionId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_QUESTION_GROUP, key,
                        BATCH_COUNT_FIELDS, null)
                .filter(r -> batchId.equals(r.get(Constants.BATCH_ID))
                        && Constants.STATUS_ACTIVE.equals(r.get(Constants.STATUS)))
                .count();
    }

    public Mono<Boolean> isLaunched(String programId, String sessionId, String groupId) {
        // one partition (program, session): every launched group of every batch of the session; small
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.SESSION_ID, sessionId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_SESSION_LINK, key,
                        List.of(Constants.GROUP_ID), null)
                .any(r -> groupId.equals(r.get(Constants.GROUP_ID)));
    }

    static StoredInteraction toGroup(Map<String, Object> r) {
        return new StoredInteraction((String) r.get(Constants.PROGRAM_ID), (String) r.get(Constants.SESSION_ID),
                (String) r.get(Constants.GROUP_ID), (String) r.get(Constants.BATCH_ID), (String) r.get(Constants.TITLE),
                (String) r.get(Constants.DESCRIPTION), (String) r.get(Constants.SOURCE_GROUP_ID),
                (String) r.get(Constants.STATUS), (String) r.get(Constants.CREATED_BY),
                (Instant) r.get(Constants.CREATED_ON), (String) r.get(Constants.UPDATED_BY),
                (Instant) r.get(Constants.UPDATED_ON));
    }

    static StoredQuestion toQuestion(Map<String, Object> r) {
        return new StoredQuestion((UUID) r.get(Constants.QUESTION_ID), (String) r.get(Constants.TYPE),
                (String) r.get(Constants.MODE), (String) r.get(Constants.BODY), (Integer) r.get(Constants.MAX_CHARS),
                (String) r.get(Constants.STATUS), (Instant) r.get(Constants.UPDATED_ON));
    }

    static Map<String, Object> groupRow(GroupRow g) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.PROGRAM_ID, g.programId());
        m.put(Constants.SESSION_ID, g.sessionId());
        m.put(Constants.GROUP_ID, g.groupId());
        m.put(Constants.BATCH_ID, g.batchId());
        m.put(Constants.TITLE, g.title());
        m.put(Constants.DESCRIPTION, g.description());
        m.put(Constants.SOURCE_GROUP_ID, g.sourceGroupId());
        m.put(Constants.STATUS, g.status());
        m.put(Constants.CREATED_BY, g.createdBy());
        m.put(Constants.CREATED_ON, g.createdOn());
        m.put(Constants.UPDATED_BY, g.createdBy());
        m.put(Constants.UPDATED_ON, g.createdOn());
        return m;
    }

    static Map<String, Object> questionRow(String programId, String groupId, QuestionRow q, String status, String by,
            Instant at) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.PROGRAM_ID, programId);
        m.put(Constants.GROUP_ID, groupId);
        m.put(Constants.QUESTION_ID, q.questionId());
        m.put(Constants.TYPE, q.type());
        m.put(Constants.MODE, q.mode());
        m.put(Constants.BODY, q.body());
        m.put(Constants.MAX_CHARS, q.maxChars());
        m.put(Constants.STATUS, status);
        m.put(Constants.CREATED_BY, by);
        m.put(Constants.CREATED_ON, at);
        m.put(Constants.UPDATED_BY, by);
        m.put(Constants.UPDATED_ON, at);
        return m;
    }
}
