package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** In-memory QuestionGroupRepositoryImpl for controller / service tests. */
public class FakeQuestionGroupRepository extends QuestionGroupRepositoryImpl {

    public FakeQuestionGroupRepository() {
        super(null, TestSettings.settings(), null);
    }

    public final List<GroupRow> savedGroups = new ArrayList<>();
    public final List<List<QuestionRow>> savedQuestions = new ArrayList<>();
    /** What create returns (e.g. Mono.error(RtsApiException.tryAgain())). */
    public Mono<Void> createResult = Mono.empty();
    /** Stored rows for the read side: key "program|session|group" and "program|group". */
    public final Map<String, StoredInteraction> groups = new HashMap<>();
    public final Map<String, List<StoredQuestion>> questions = new HashMap<>();
    public final Set<String> launched = new HashSet<>();
    /** When set, every read fails with it (store down). */
    public RuntimeException readError;
    /** What update / markDeleted return (e.g. Mono.error(RtsApiException.tryAgain())); applied to the store only when empty. */
    public Mono<Void> writeResult = Mono.empty();
    public final List<InteractionChange> updates = new ArrayList<>();
    public final List<List<UUID>> replaced = new ArrayList<>();
    public final List<String> deletes = new ArrayList<>();
    /**
     * Run inside update / markDeleted just before their condition is checked: a change made here acts like a
     * simultaneous request (on another pod) that got to Cassandra first.
     */
    public Runnable beforeWrite = () -> { };

    public void store(StoredInteraction g, List<StoredQuestion> qs) {
        groups.put(g.programId() + "|" + g.sessionId() + "|" + g.groupId(), g);
        questions.put(g.programId() + "|" + g.groupId(), qs);
    }

    @Override
    public Mono<Void> create(GroupRow group, List<QuestionRow> rows) {
        savedGroups.add(group);
        savedQuestions.add(rows);
        return createResult;
    }

    @Override
    public Mono<StoredInteraction> findGroup(String programId, String sessionId, String groupId) {
        return readError != null ? Mono.error(readError)
                : Mono.justOrEmpty(groups.get(programId + "|" + sessionId + "|" + groupId));
    }

    /** How many times the program partition was looked up (findGroupInProgram). */
    public int programLookups;

    @Override
    public Mono<StoredInteraction> findGroupInProgram(String programId, String groupId) {
        programLookups++;
        return readError != null ? Mono.error(readError) : Mono.justOrEmpty(groups.values().stream()
                .filter(g -> g.programId().equals(programId) && g.groupId().equals(groupId)).findFirst());
    }

    @Override
    public Flux<StoredQuestion> findQuestions(String programId, String groupId) {
        return readError != null ? Flux.error(readError)
                : Flux.fromIterable(questions.getOrDefault(programId + "|" + groupId, List.of()));
    }

    @Override
    public Mono<Boolean> update(InteractionChange c, java.time.Instant expectedUpdatedOn, List<QuestionRow> rows) {
        updates.add(c);
        return writeResult.then(Mono.fromSupplier(() -> {
            beforeWrite.run();
            String key = c.programId() + "|" + c.sessionId() + "|" + c.groupId();
            StoredInteraction g = groups.get(key);
            // same condition as the Cassandra one: still ACTIVE and still the version the caller read
            if (g == null || !"ACTIVE".equals(g.status()) || !expectedUpdatedOn.equals(g.updatedOn())) {
                return false;
            }
            groups.put(key, new StoredInteraction(g.programId(), g.sessionId(), g.groupId(), g.batchId(), c.title(),
                    c.description(), g.sourceGroupId(), g.status(), g.createdBy(), g.createdOn(), c.updatedBy(),
                    c.updatedOn()));
            List<UUID> retired = new ArrayList<>();
            List<StoredQuestion> next = new ArrayList<>();
            for (StoredQuestion q : questions.getOrDefault(c.programId() + "|" + c.groupId(), List.of())) {
                if ("ACTIVE".equals(q.status())) {
                    retired.add(q.questionId());
                    next.add(new StoredQuestion(q.questionId(), q.type(), q.mode(), q.body(), q.maxChars(),
                            "DELETED", c.updatedOn()));
                } else {
                    next.add(q);
                }
            }
            replaced.add(retired);
            rows.forEach(r -> next.add(new StoredQuestion(r.questionId(), r.type(), r.mode(), r.body(), r.maxChars(),
                    "ACTIVE", c.updatedOn())));
            questions.put(c.programId() + "|" + c.groupId(), next);
            return true;
        }));
    }

    /** Partial updates that got through: edited / kept / added per call. */
    public final List<List<QuestionRow>> patchedEdited = new ArrayList<>();

    @Override
    public Mono<Boolean> patch(InteractionChange c, java.time.Instant expectedUpdatedOn, List<QuestionRow> edited,
            List<UUID> kept, List<QuestionRow> added) {
        updates.add(c);
        return writeResult.then(Mono.fromSupplier(() -> {
            beforeWrite.run();
            String key = c.programId() + "|" + c.sessionId() + "|" + c.groupId();
            StoredInteraction g = groups.get(key);
            if (g == null || !"ACTIVE".equals(g.status()) || !expectedUpdatedOn.equals(g.updatedOn())) {
                return false;
            }
            groups.put(key, new StoredInteraction(g.programId(), g.sessionId(), g.groupId(), g.batchId(), c.title(),
                    c.description(), g.sourceGroupId(), g.status(), g.createdBy(), g.createdOn(), c.updatedBy(),
                    c.updatedOn()));
            Map<UUID, QuestionRow> byId = new HashMap<>();
            edited.forEach(r -> byId.put(r.questionId(), r));
            Set<UUID> keep = new HashSet<>(kept);
            List<StoredQuestion> next = new ArrayList<>();
            for (StoredQuestion q : questions.getOrDefault(c.programId() + "|" + c.groupId(), List.of())) {
                QuestionRow r = byId.get(q.questionId());
                if (r != null) {
                    next.add(new StoredQuestion(q.questionId(), r.type(), r.mode(), r.body(), r.maxChars(), "ACTIVE",
                            c.updatedOn()));
                } else if (keep.contains(q.questionId())) {
                    next.add(new StoredQuestion(q.questionId(), q.type(), q.mode(), q.body(), q.maxChars(), q.status(),
                            c.updatedOn()));
                } else if ("ACTIVE".equals(q.status())) {
                    next.add(new StoredQuestion(q.questionId(), q.type(), q.mode(), q.body(), q.maxChars(), "DELETED",
                            c.updatedOn()));
                } else {
                    next.add(q);
                }
            }
            added.forEach(r -> next.add(new StoredQuestion(r.questionId(), r.type(), r.mode(), r.body(),
                    r.maxChars(), "ACTIVE", c.updatedOn())));
            questions.put(c.programId() + "|" + c.groupId(), next);
            patchedEdited.add(edited);
            return true;
        }));
    }

    @Override
    public Mono<Boolean> markDeleted(String programId, String sessionId, String groupId, String by,
            java.time.Instant at) {
        String key = programId + "|" + sessionId + "|" + groupId;
        deletes.add(key);
        return writeResult.then(Mono.fromSupplier(() -> {
            beforeWrite.run();
            StoredInteraction g = groups.get(key);
            if (g == null || !"ACTIVE".equals(g.status())) {
                return false;
            }
            groups.put(key, new StoredInteraction(g.programId(), g.sessionId(), g.groupId(), g.batchId(), g.title(),
                    g.description(), g.sourceGroupId(), "DELETED", g.createdBy(), g.createdOn(), by, at));
            return true;
        }));
    }

    @Override
    public Mono<Boolean> lock(String programId, String sessionId, String groupId, Instant expectedUpdatedOn) {
        String key = programId + "|" + sessionId + "|" + groupId;
        return writeResult.then(Mono.fromSupplier(() -> {
            beforeWrite.run();
            StoredInteraction g = groups.get(key);
            if (g == null || !"ACTIVE".equals(g.status())
                    || (expectedUpdatedOn != null && !expectedUpdatedOn.equals(g.updatedOn()))) {
                return false;
            }
            groups.put(key, new StoredInteraction(g.programId(), g.sessionId(), g.groupId(), g.batchId(), g.title(),
                    g.description(), g.sourceGroupId(), "LOCKED", g.createdBy(), g.createdOn(), g.updatedBy(),
                    g.updatedOn()));
            return true;
        }));
    }

    @Override
    public Mono<Long> countActiveBatchGroups(String programId, String sessionId, String batchId) {
        return Mono.just(groups.values().stream().filter(g -> g.programId().equals(programId)
                && g.sessionId().equals(sessionId) && batchId.equals(g.batchId()) && "ACTIVE".equals(g.status()))
                .count());
    }

    @Override
    public Mono<Boolean> isLaunched(String programId, String sessionId, String groupId) {
        return Mono.just(launched.contains(programId + "|" + sessionId + "|" + groupId));
    }
}
