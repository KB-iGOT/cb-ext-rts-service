package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.QuestionGroupRepository;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** In-memory QuestionGroupRepository for controller / service tests. */
public class FakeQuestionGroupRepository implements QuestionGroupRepository {

    public final List<GroupRow> savedGroups = new ArrayList<>();
    public final List<List<QuestionRow>> savedQuestions = new ArrayList<>();
    /** What create returns (e.g. Mono.error(RtsApiException.tryAgain())). */
    public Mono<Void> createResult = Mono.empty();
    /** Stored rows for the read side: key "program|session|group" and "program|group". */
    public final Map<String, StoredGroup> groups = new HashMap<>();
    public final Map<String, List<StoredQuestion>> questions = new HashMap<>();
    public final Set<String> launched = new HashSet<>();
    /** When set, every read fails with it (store down). */
    public RuntimeException readError;
    /** What update / markDeleted return (e.g. Mono.error(RtsApiException.tryAgain())); applied to the store only when empty. */
    public Mono<Void> writeResult = Mono.empty();
    public final List<GroupChange> updates = new ArrayList<>();
    public final List<List<UUID>> replaced = new ArrayList<>();
    public final List<String> deletes = new ArrayList<>();

    public void store(StoredGroup g, List<StoredQuestion> qs) {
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
    public Mono<StoredGroup> findGroup(String programId, String sessionId, String groupId) {
        return readError != null ? Mono.error(readError)
                : Mono.justOrEmpty(groups.get(programId + "|" + sessionId + "|" + groupId));
    }

    @Override
    public Flux<StoredQuestion> findQuestions(String programId, String groupId) {
        return readError != null ? Flux.error(readError)
                : Flux.fromIterable(questions.getOrDefault(programId + "|" + groupId, List.of()));
    }

    @Override
    public Mono<Void> update(GroupChange c, List<UUID> replacedQuestionIds, List<QuestionRow> rows) {
        updates.add(c);
        replaced.add(replacedQuestionIds);
        return writeResult.doOnSuccess(v -> {
            String key = c.programId() + "|" + c.sessionId() + "|" + c.groupId();
            StoredGroup g = groups.get(key);
            groups.put(key, new StoredGroup(g.programId(), g.sessionId(), g.groupId(), g.batchId(), c.title(),
                    c.description(), g.sourceGroupId(), g.status(), g.createdBy(), g.createdOn(), c.updatedBy(),
                    c.updatedOn()));
            List<StoredQuestion> next = new ArrayList<>();
            for (StoredQuestion q : questions.getOrDefault(c.programId() + "|" + c.groupId(), List.of())) {
                next.add(replacedQuestionIds.contains(q.questionId()) ? new StoredQuestion(q.questionId(), q.type(),
                        q.mode(), q.body(), q.maxChars(), "DELETED") : q);
            }
            rows.forEach(r -> next.add(new StoredQuestion(r.questionId(), r.type(), r.mode(), r.body(), r.maxChars(),
                    "ACTIVE")));
            questions.put(c.programId() + "|" + c.groupId(), next);
        });
    }

    @Override
    public Mono<Void> markDeleted(String programId, String sessionId, String groupId, String by,
            java.time.Instant at) {
        String key = programId + "|" + sessionId + "|" + groupId;
        deletes.add(key);
        return writeResult.doOnSuccess(v -> {
            StoredGroup g = groups.get(key);
            groups.put(key, new StoredGroup(g.programId(), g.sessionId(), g.groupId(), g.batchId(), g.title(),
                    g.description(), g.sourceGroupId(), "DELETED", g.createdBy(), g.createdOn(), by, at));
        });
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
