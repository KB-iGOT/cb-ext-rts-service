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
public class CassandraLaunchRepository implements LaunchRepository {

    /** Columns read for a launch. */
    static final List<String> LAUNCH_FIELDS = List.of(Constants.PROGRAM_ID, Constants.SESSION_ID, Constants.BATCH_ID,
            Constants.GROUP_ID, Constants.SOURCE_PROGRAM_ID, Constants.SOURCE_SESSION_ID, Constants.RTS_CODE,
            Constants.LIVE_STATUS, Constants.LAUNCHED_BY, Constants.LAUNCHED_ON, Constants.ENDED_ON,
            Constants.END_REASON);

    private final CassandraOperation cassandra;
    private final String keyspace;

    public CassandraLaunchRepository(CassandraOperation cassandra, RtsApiSettings settings) {
        this.cassandra = cassandra;
        this.keyspace = settings.cassandra().keyspace();
    }

    @Override
    public Mono<Launch> findLaunch(String programId, String sessionId, String batchId, String groupId) {
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_SESSION_LINK,
                        key(programId, sessionId, batchId, groupId), LAUNCH_FIELDS, 1)
                .next()
                .map(CassandraLaunchRepository::toLaunch);
    }

    @Override
    public Mono<Boolean> insertLaunch(Launch l) {
        Map<String, Object> row = key(l.programId(), l.sessionId(), l.batchId(), l.groupId());
        row.put(Constants.SOURCE_PROGRAM_ID, l.sourceProgramId());
        row.put(Constants.SOURCE_SESSION_ID, l.sourceSessionId());
        row.put(Constants.STATUS, Constants.STATUS_ACTIVE);
        row.put(Constants.RTS_CODE, l.rtsCode());
        row.put(Constants.LIVE_STATUS, l.liveStatus());
        row.put(Constants.ADDED_BY, l.launchedBy());
        row.put(Constants.ADDED_ON, l.launchedOn());
        row.put(Constants.LAUNCHED_BY, l.launchedBy());
        row.put(Constants.LAUNCHED_ON, l.launchedOn());
        row.put(Constants.UPDATED_BY, l.launchedBy());
        row.put(Constants.UPDATED_ON, l.launchedOn());
        return cassandra.insertRecordIfNotExists(keyspace, Constants.TABLE_RTS_SESSION_LINK, row);
    }

    @Override
    public Mono<Boolean> endLaunch(String programId, String sessionId, String batchId, String groupId,
            String endedBy, Instant endedOn, String endReason, Integer joinedCount) {
        Map<String, Object> set = new LinkedHashMap<>();
        set.put(Constants.LIVE_STATUS, Constants.LIVE_STATUS_ENDED);
        set.put(Constants.ENDED_BY, endedBy);
        set.put(Constants.ENDED_ON, endedOn);
        set.put(Constants.END_REASON, endReason);
        set.put(Constants.JOINED_COUNT, joinedCount);
        set.put(Constants.UPDATED_ON, endedOn);
        return cassandra.updateRecordIf(keyspace, Constants.TABLE_RTS_SESSION_LINK, set,
                key(programId, sessionId, batchId, groupId),
                Map.of(Constants.LIVE_STATUS, Constants.LIVE_STATUS_LIVE));
    }

    private static Map<String, Object> key(String programId, String sessionId, String batchId, String groupId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.SESSION_ID, sessionId);
        key.put(Constants.BATCH_ID, batchId);
        key.put(Constants.GROUP_ID, groupId);
        return key;
    }

    static Launch toLaunch(Map<String, Object> r) {
        return new Launch((String) r.get(Constants.PROGRAM_ID), (String) r.get(Constants.SESSION_ID),
                (String) r.get(Constants.BATCH_ID), (String) r.get(Constants.GROUP_ID),
                (String) r.get(Constants.SOURCE_PROGRAM_ID), (String) r.get(Constants.SOURCE_SESSION_ID),
                (String) r.get(Constants.RTS_CODE), (String) r.get(Constants.LIVE_STATUS),
                (String) r.get(Constants.LAUNCHED_BY), (Instant) r.get(Constants.LAUNCHED_ON),
                (Instant) r.get(Constants.ENDED_ON), (String) r.get(Constants.END_REASON));
    }
}
