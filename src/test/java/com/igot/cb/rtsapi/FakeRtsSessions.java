package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import reactor.core.publisher.Mono;

/** In-memory rts_session_link for tests: one row per (program, session, batch, group). */
public class FakeRtsSessions extends RtsSessionRepositoryImpl {

    public FakeRtsSessions() {
        super(null, TestSettings.settings());
    }
    public final Map<String, RtsSessionRecord> rows = new ConcurrentHashMap<>();
    public Runnable beforeInsert = () -> { };

    public static String key(String p, String s, String b, String g) {
        return p + "|" + s + "|" + b + "|" + g;
    }

    @Override
    public Mono<RtsSessionRecord> findRtsSession(String p, String s, String b, String g) {
        return Mono.justOrEmpty(rows.get(key(p, s, b, g)));
    }

    /** Plain INSERT (overwrites, like Cassandra). */
    @Override
    public Mono<Void> insertRtsSession(RtsSessionRecord l) {
        return Mono.fromRunnable(() -> {
            beforeInsert.run();
            rows.put(key(l.programId(), l.sessionId(), l.batchId(), l.groupId()), l);
        });
    }

    /** Plain UPDATE (an update of a missing row writes one, like Cassandra). */
    @Override
    public Mono<Void> endRtsSession(String p, String s, String b, String g, RtsSessionRepositoryImpl.RunEnd end) {
        Instant endedOn = end.endedOn();
        String endReason = end.endReason();
        return Mono.fromRunnable(() -> {
            RtsSessionRecord l = rows.get(key(p, s, b, g));
            rows.put(key(p, s, b, g), l == null
                    ? new RtsSessionRecord(p, s, b, g, null, null, null, "ENDED", null, null, endedOn, endReason)
                    : new RtsSessionRecord(p, s, b, g, l.sourceProgramId(), l.sourceSessionId(), l.rtsCode(), "ENDED",
                            l.launchedBy(), l.launchedOn(), endedOn, endReason));
        });
    }
}
