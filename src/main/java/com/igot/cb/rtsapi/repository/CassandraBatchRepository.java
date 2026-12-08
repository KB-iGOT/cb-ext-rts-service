package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Date;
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
            Constants.BATCH_CREATED_BY, Constants.BATCH_COTRAINERS, Constants.BATCH_START_DATE, Constants.BATCH_END_DATE);
    /** Column read to check an enrolment. */
    static final List<String> ENROLMENT_FIELDS = List.of(Constants.ENROLMENT_ACTIVE);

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

    @Override
    public Mono<Boolean> isEnrolled(String userId, String programId, String batchId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.ENROLMENT_USER_ID, userId);
        key.put(Constants.COURSE_ID, programId);
        key.put(Constants.COURSE_BATCH_ID, batchId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_USER_ENROLMENTS, key, ENROLMENT_FIELDS, 1)
                .next()
                .map(r -> Boolean.TRUE.equals(r.get(Constants.ENROLMENT_ACTIVE)))
                .defaultIfEmpty(false);
    }

    @SuppressWarnings("unchecked")
    static BatchView toBatch(Map<String, Object> r) {
        Object coTrainers = r.get(Constants.BATCH_COTRAINERS);
        return new BatchView((String) r.get(Constants.COURSE_ID), (String) r.get(Constants.COURSE_BATCH_ID),
                (String) r.get(Constants.BATCH_CREATED_BY),
                coTrainers instanceof List<?> l ? (List<String>) l : List.of(),
                day(r.get(Constants.BATCH_START_DATE)), day(r.get(Constants.BATCH_END_DATE)));
    }

    /** A course_batch timestamp as the day it stands for (course-service saves a day, shifted for IST). */
    static LocalDate day(Object timestamp) {
        if (timestamp instanceof Instant i) {
            return LocalDate.ofInstant(i, Constants.BATCH_ZONE);
        }
        if (timestamp instanceof Date d) {
            return LocalDate.ofInstant(d.toInstant(), Constants.BATCH_ZONE);
        }
        return null;
    }
}
