package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.BatchRepositoryImpl;
import java.util.HashSet;
import java.util.Map;
import java.util.HashMap;
import java.util.Set;
import java.util.function.BiFunction;
import reactor.core.publisher.Mono;

/** BatchRepositoryImpl for tests: batches from a function; enrolments are "userId|programId|batchId" entries. */
public class FakeBatchRepository extends BatchRepositoryImpl {

    private final BiFunction<String, String, Mono<BatchView>> batches;
    public final Set<String> enrolments = new HashSet<>();
    /** batch_attributes JSON by "programId|batchId". */
    public final Map<String, String> attributes = new HashMap<>();

    public FakeBatchRepository(BiFunction<String, String, Mono<BatchView>> batches) {
        super(null, TestSettings.settings());
        this.batches = batches;
    }

    @Override
    public Mono<BatchView> findBatch(String programId, String batchId) {
        return batches.apply(programId, batchId);
    }

    @Override
    public Mono<String> findBatchAttributes(String programId, String batchId) {
        return Mono.justOrEmpty(attributes.get(programId + "|" + batchId));
    }

    @Override
    public Mono<Boolean> isEnrolled(String userId, String programId, String batchId) {
        return Mono.just(enrolments.contains(userId + "|" + programId + "|" + batchId));
    }
}
