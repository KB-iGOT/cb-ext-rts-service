package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.BatchRepository;
import java.util.HashSet;
import java.util.Set;
import java.util.function.BiFunction;
import reactor.core.publisher.Mono;

/** BatchRepository for tests: batches from a function; enrolments are "userId|programId|batchId" entries. */
public class FakeBatchRepository implements BatchRepository {

    private final BiFunction<String, String, Mono<BatchView>> batches;
    public final Set<String> enrolments = new HashSet<>();

    public FakeBatchRepository(BiFunction<String, String, Mono<BatchView>> batches) {
        this.batches = batches;
    }

    @Override
    public Mono<BatchView> findBatch(String programId, String batchId) {
        return batches.apply(programId, batchId);
    }

    @Override
    public Mono<Boolean> isEnrolled(String userId, String programId, String batchId) {
        return Mono.just(enrolments.contains(userId + "|" + programId + "|" + batchId));
    }
}
