package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import com.igot.cb.rtsapi.repository.RtsSessionStoreImpl;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import reactor.core.publisher.Mono;

/** In-memory {@link RtsSessionStoreImpl} with the Redis semantics: claim = SET NX, end = LIVE to ENDED once. */
public class FakeRtsSessionStore extends RtsSessionStoreImpl {

    public FakeRtsSessionStore() {
        super(null, null);
    }
    public final Map<String, RtsSessionRecord> launches = new ConcurrentHashMap<>();
    public final Map<String, Duration> ttls = new ConcurrentHashMap<>();
    /** Runs just before a claim (to let "another pod" claim first). */
    public Runnable beforeClaim = () -> { };

    @Override
    public Mono<Boolean> claim(RtsSessionRecord l, Duration ttl) {
        return Mono.fromSupplier(() -> {
            beforeClaim.run();
            String key = FakeRtsSessions.key(l.programId(), l.sessionId(), l.batchId(), l.groupId());
            boolean first = launches.putIfAbsent(key, l) == null;
            if (first) {
                ttls.put(key, ttl);
            }
            return first;
        });
    }

    @Override
    public Mono<RtsSessionRecord> find(String p, String s, String b, String g) {
        return Mono.justOrEmpty(launches.get(FakeRtsSessions.key(p, s, b, g)));
    }

    @Override
    public Mono<Void> remove(String p, String s, String b, String g) {
        return Mono.fromRunnable(() -> launches.remove(FakeRtsSessions.key(p, s, b, g)));
    }

    @Override
    public Mono<EndResult> end(String p, String s, String b, String g, String endedBy, Instant endedOn,
            String endReason) {
        return Mono.fromSupplier(() -> {
            String key = FakeRtsSessions.key(p, s, b, g);
            RtsSessionRecord l = launches.get(key);
            if (l == null) {
                return EndResult.NOT_FOUND;
            }
            if (!"LIVE".equals(l.liveStatus())) {
                return EndResult.ALREADY_ENDED;
            }
            launches.put(key, new RtsSessionRecord(p, s, b, g, l.sourceProgramId(), l.sourceSessionId(), l.rtsCode(),
                    "ENDED",
                    l.launchedBy(), l.launchedOn(), endedOn, endReason));
            return EndResult.ENDED;
        });
    }
}
