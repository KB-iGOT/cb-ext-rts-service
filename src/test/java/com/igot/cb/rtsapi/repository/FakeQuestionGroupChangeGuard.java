package com.igot.cb.rtsapi.repository;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import reactor.core.publisher.Mono;

/** In-memory QuestionGroupChangeGuardImpl with the same rules as interaction-status.lua. */
public class FakeQuestionGroupChangeGuard extends QuestionGroupChangeGuardImpl {

    public FakeQuestionGroupChangeGuard() {
        super(null);
    }

    private record Status(String status, Instant version) {
    }

    private final Map<String, Status> statuses = new ConcurrentHashMap<>();

    @Override
    public Mono<Boolean> claimVersion(String groupId, Instant seenVersion, Instant newVersion) {
        return Mono.fromSupplier(() -> change(groupId, seenVersion, s -> sameVersion(s, seenVersion)
                ? new Status(s.status(), newVersion) : null));
    }

    @Override
    public Mono<Boolean> markDeleted(String groupId) {
        return Mono.fromSupplier(() -> change(groupId, null, s -> new Status("DELETED", s.version())));
    }

    @Override
    public Mono<Boolean> lock(String groupId, Instant seenVersion) {
        return Mono.fromSupplier(() -> {
            Status s = statuses.get(groupId);
            if (s != null && "LOCKED".equals(s.status())) {
                return true;
            }
            return change(groupId, seenVersion, c -> sameVersion(c, seenVersion)
                    ? new Status("LOCKED", c.version()) : null);
        });
    }

    @Override
    public Mono<Void> forget(String groupId) {
        return Mono.fromRunnable(() -> statuses.remove(groupId));
    }

    private static boolean sameVersion(Status s, Instant seen) {
        return seen == null || Objects.equals(s.version(), seen);
    }

    private synchronized boolean change(String groupId, Instant seen,
            java.util.function.UnaryOperator<Status> whenActive) {
        Status s = statuses.computeIfAbsent(groupId, k -> new Status("ACTIVE", seen));
        if (!"ACTIVE".equals(s.status())) {
            return false;
        }
        Status next = whenActive.apply(s);
        if (next == null) {
            return false;
        }
        statuses.put(groupId, next);
        return true;
    }
}
