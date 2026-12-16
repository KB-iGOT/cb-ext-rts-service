package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.LaunchRepository.LaunchRecord;
import com.igot.cb.rtsapi.repository.LaunchStore;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import reactor.core.publisher.Mono;

/** In-memory {@link LaunchStore} with the Redis semantics: claim = SET NX, end = LIVE to ENDED once. */
public final class FakeLaunchStore implements LaunchStore {
    public final Map<String, LaunchRecord> launches = new ConcurrentHashMap<>();
    public final Map<String, Duration> ttls = new ConcurrentHashMap<>();
    /** Runs just before a claim (to let "another pod" claim first). */
    public Runnable beforeClaim = () -> { };

    @Override
    public Mono<Boolean> claim(LaunchRecord l, Duration ttl) {
        return Mono.fromSupplier(() -> {
            beforeClaim.run();
            String key = FakeLaunches.key(l.programId(), l.sessionId(), l.batchId(), l.groupId());
            boolean first = launches.putIfAbsent(key, l) == null;
            if (first) {
                ttls.put(key, ttl);
            }
            return first;
        });
    }

    @Override
    public Mono<LaunchRecord> find(String p, String s, String b, String g) {
        return Mono.justOrEmpty(launches.get(FakeLaunches.key(p, s, b, g)));
    }

    @Override
    public Mono<Void> remove(String p, String s, String b, String g) {
        return Mono.fromRunnable(() -> launches.remove(FakeLaunches.key(p, s, b, g)));
    }

    @Override
    public Mono<EndResult> end(String p, String s, String b, String g, String endedBy, Instant endedOn,
            String endReason) {
        return Mono.fromSupplier(() -> {
            String key = FakeLaunches.key(p, s, b, g);
            LaunchRecord l = launches.get(key);
            if (l == null) {
                return EndResult.NOT_FOUND;
            }
            if (!"LIVE".equals(l.liveStatus())) {
                return EndResult.ALREADY_ENDED;
            }
            launches.put(key, new LaunchRecord(p, s, b, g, l.sourceProgramId(), l.sourceSessionId(), l.rtsCode(),
                    "ENDED",
                    l.launchedBy(), l.launchedOn(), endedOn, endReason));
            return EndResult.ENDED;
        });
    }
}
