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

    @Override
    public Mono<Boolean> insertLaunch(Launch l) {
        return Mono.fromSupplier(() -> {
            beforeInsert.run();
            return rows.putIfAbsent(key(l.programId(), l.sessionId(), l.batchId(), l.groupId()), l) == null;
        });
    }

    @Override
    public Mono<Boolean> endLaunch(String p, String s, String b, String g, String endedBy, Instant endedOn,
            String endReason, Integer joinedCount) {
        return Mono.fromSupplier(() -> {
            Launch l = rows.get(key(p, s, b, g));
            if (l == null || !"LIVE".equals(l.liveStatus())) {
                return false;
            }
            rows.put(key(p, s, b, g), new Launch(p, s, b, g, l.sourceProgramId(), l.sourceSessionId(),
                    l.rtsCode(), "ENDED", l.launchedBy(), l.launchedOn(), endedOn, endReason));
            return true;
        });
    }
}
