package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.QuestionGroupRepository;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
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
    public Mono<Optional<StoredGroup>> findGroup(String programId, String sessionId, String groupId) {
        return readError != null ? Mono.error(readError)
                : Mono.just(Optional.ofNullable(groups.get(programId + "|" + sessionId + "|" + groupId)));
    }

    @Override
    public Flux<StoredQuestion> findQuestions(String programId, String groupId) {
        return readError != null ? Flux.error(readError)
                : Flux.fromIterable(questions.getOrDefault(programId + "|" + groupId, List.of()));
    }

    @Override
    public Mono<Boolean> isLaunched(String programId, String sessionId, String groupId) {
        return Mono.just(launched.contains(programId + "|" + sessionId + "|" + groupId));
    }
}
