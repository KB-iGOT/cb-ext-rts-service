package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.LaunchRepository;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import reactor.core.publisher.Mono;

/** In-memory rts_session_link for tests: one row per (program, session, batch, group). */
public final class FakeLaunches implements LaunchRepository {
    public final Map<String, Launch> rows = new ConcurrentHashMap<>();
    public Runnable beforeInsert = () -> { };

    public static String key(String p, String s, String b, String g) {
        return p + "|" + s + "|" + b + "|" + g;
    }

    @Override
    public Mono<Launch> findLaunch(String p, String s, String b, String g) {
        return Mono.justOrEmpty(rows.get(key(p, s, b, g)));
    }

    /** Plain INSERT (overwrites, like Cassandra). */
    @Override
    public Mono<Void> insertLaunch(Launch l) {
        return Mono.fromRunnable(() -> {
            beforeInsert.run();
            rows.put(key(l.programId(), l.sessionId(), l.batchId(), l.groupId()), l);
        });
    }

    /** Plain UPDATE (an update of a missing row writes one, like Cassandra). */
    @Override
    public Mono<Void> endLaunch(String p, String s, String b, String g, LaunchRepository.RunEnd end) {
        Instant endedOn = end.endedOn();
        String endReason = end.endReason();
        return Mono.fromRunnable(() -> {
            Launch l = rows.get(key(p, s, b, g));
            rows.put(key(p, s, b, g), l == null
                    ? new Launch(p, s, b, g, null, null, null, "ENDED", null, null, endedOn, endReason)
                    : new Launch(p, s, b, g, l.sourceProgramId(), l.sourceSessionId(), l.rtsCode(), "ENDED",
                            l.launchedBy(), l.launchedOn(), endedOn, endReason));
        });
    }
}
