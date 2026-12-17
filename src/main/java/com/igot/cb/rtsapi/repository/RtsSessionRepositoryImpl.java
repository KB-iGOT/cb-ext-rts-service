package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** rts_session_link through {@link CassandraOperation}; every read and write is one row by its full key. */
@Component
public class RtsSessionRepositoryImpl {

    /**
     * One launch. programId / sessionId / batchId: where it runs. sourceProgramId / sourceSessionId: where the group's
     * row is (rts_question_group); differ from programId / sessionId when the group is reused from another session.
     * liveStatus: LIVE or ENDED.
     */
    public record RtsSessionRecord(String programId, String sessionId, String batchId, String groupId, String sourceProgramId,
            String sourceSessionId, String rtsCode, String liveStatus, String launchedBy, Instant launchedOn,
            Instant endedOn, String endReason) {
    }

    /** How a run ended: who ended it (null when not a person), when, why, and how many had joined. */
    public record RunEnd(String endedBy, Instant endedOn, String endReason, Integer joinedCount) {
    }

    /** Columns read for a launch. */
    static final List<String> LAUNCH_FIELDS = List.of(Constants.PROGRAM_ID, Constants.SESSION_ID, Constants.BATCH_ID,
            Constants.GROUP_ID, Constants.SOURCE_PROGRAM_ID, Constants.SOURCE_SESSION_ID, Constants.RTS_CODE,
            Constants.LIVE_STATUS, Constants.LAUNCHED_BY, Constants.LAUNCHED_ON, Constants.ENDED_ON,
            Constants.END_REASON);

    private final CassandraOperation cassandra;
    private final String keyspace;

    public RtsSessionRepositoryImpl(CassandraOperation cassandra, RtsApiSettings settings) {
        this.cassandra = cassandra;
        this.keyspace = settings.cassandra().keyspace();
    }

    public Mono<RtsSessionRecord> findRtsSession(String programId, String sessionId, String batchId, String groupId) {
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_SESSION_LINK,
                        key(programId, sessionId, batchId, groupId), LAUNCH_FIELDS, 1)
                .next()
                .map(RtsSessionRepositoryImpl::toLaunch);
    }

    public Mono<Void> insertRtsSession(RtsSessionRecord rtsSession) {
        Map<String, Object> row = key(rtsSession.programId(), rtsSession.sessionId(), rtsSession.batchId(), rtsSession.groupId());
        row.put(Constants.SOURCE_PROGRAM_ID, rtsSession.sourceProgramId());
        row.put(Constants.SOURCE_SESSION_ID, rtsSession.sourceSessionId());
        row.put(Constants.STATUS, Constants.STATUS_ACTIVE);
        row.put(Constants.RTS_CODE, rtsSession.rtsCode());
        row.put(Constants.LIVE_STATUS, rtsSession.liveStatus());
        row.put(Constants.ADDED_BY, rtsSession.launchedBy());
        row.put(Constants.ADDED_ON, rtsSession.launchedOn());
        row.put(Constants.LAUNCHED_BY, rtsSession.launchedBy());
        row.put(Constants.LAUNCHED_ON, rtsSession.launchedOn());
        row.put(Constants.UPDATED_BY, rtsSession.launchedBy());
        row.put(Constants.UPDATED_ON, rtsSession.launchedOn());
        return cassandra.insertRecord(keyspace, Constants.TABLE_RTS_SESSION_LINK, row);
    }

    public Mono<Void> endRtsSession(String programId, String sessionId, String batchId, String groupId, RunEnd end) {
        Map<String, Object> set = new LinkedHashMap<>();
        set.put(Constants.LIVE_STATUS, Constants.LIVE_STATUS_ENDED);
        set.put(Constants.ENDED_BY, end.endedBy());
        set.put(Constants.ENDED_ON, end.endedOn());
        set.put(Constants.END_REASON, end.endReason());
        set.put(Constants.JOINED_COUNT, end.joinedCount());
        set.put(Constants.UPDATED_ON, end.endedOn());
        return cassandra.updateRecord(keyspace, Constants.TABLE_RTS_SESSION_LINK, set,
                key(programId, sessionId, batchId, groupId)).then();
    }

    private static Map<String, Object> key(String programId, String sessionId, String batchId, String groupId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.SESSION_ID, sessionId);
        key.put(Constants.BATCH_ID, batchId);
        key.put(Constants.GROUP_ID, groupId);
        return key;
    }

    static RtsSessionRecord toLaunch(Map<String, Object> r) {
        return new RtsSessionRecord((String) r.get(Constants.PROGRAM_ID), (String) r.get(Constants.SESSION_ID),
                (String) r.get(Constants.BATCH_ID), (String) r.get(Constants.GROUP_ID),
                (String) r.get(Constants.SOURCE_PROGRAM_ID), (String) r.get(Constants.SOURCE_SESSION_ID),
                (String) r.get(Constants.RTS_CODE), (String) r.get(Constants.LIVE_STATUS),
                (String) r.get(Constants.LAUNCHED_BY), (Instant) r.get(Constants.LAUNCHED_ON),
                (Instant) r.get(Constants.ENDED_ON), (String) r.get(Constants.END_REASON));
    }
}
