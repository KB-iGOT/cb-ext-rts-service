package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * course_batch read by its primary key (courseid, batchid) through {@link CassandraOperation}: one partition, one row,
 * non-blocking. Only the columns the access checks need are selected (batch_attributes can be large and is not read).
 */
@Component
public class CassandraBatchRepository implements BatchRepository {

    static final List<String> BATCH_FIELDS = List.of(Constants.COURSE_ID, Constants.COURSE_BATCH_ID,
            Constants.BATCH_CREATED_BY, Constants.BATCH_COTRAINERS, Constants.STATUS);

    private final CassandraOperation cassandra;
    private final String keyspace;

    public CassandraBatchRepository(CassandraOperation cassandra, RtsApiSettings settings) {
        this.cassandra = cassandra;
        this.keyspace = settings.cassandra().keyspace();
    }

    @Override
    public Mono<BatchView> findBatch(String programId, String batchId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.COURSE_ID, programId);
        key.put(Constants.COURSE_BATCH_ID, batchId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_COURSE_BATCH, key, BATCH_FIELDS, 1)
                .next()
                .map(CassandraBatchRepository::toBatch);
    }

    @SuppressWarnings("unchecked")
    static BatchView toBatch(Map<String, Object> r) {
        Object coTrainers = r.get(Constants.BATCH_COTRAINERS);
        Object status = r.get(Constants.STATUS);
        return new BatchView((String) r.get(Constants.COURSE_ID), (String) r.get(Constants.COURSE_BATCH_ID),
                (String) r.get(Constants.BATCH_CREATED_BY),
                coTrainers instanceof List<?> l ? (List<String>) l : List.of(),
                status instanceof Number n ? n.intValue() : null);
    }
}
