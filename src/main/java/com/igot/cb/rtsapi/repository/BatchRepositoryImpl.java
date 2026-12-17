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
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * course_batch read by its primary key (courseid, batchid) through {@link CassandraOperation}: one partition, one row,
 * non-blocking. Only the columns the access checks need are selected; batch_attributes (can be large) only by
 * findBatchAttributes.
 */
@Component
public class BatchRepositoryImpl {

    /**
     * A batch as RTS needs it for access checks. programId = course_batch.courseid. startDate / endDate: the batch's
     * first and last day (course_batch.start_date / end_date as days in {@link Constants#BATCH_ZONE}); null if not set.
     * Running = between the two, both days included. course_batch.status is not used: course-service updates it from
     * the dates by a scheduled job, so it can be a day late.
     */
    public record BatchView(String programId, String batchId, String createdBy, List<String> coTrainers, LocalDate startDate,
            LocalDate endDate) {

        public BatchView {
            coTrainers = coTrainers == null ? List.of() : List.copyOf(coTrainers);
        }

        /** True before the batch's first day. No start date: false. */
        public boolean notStarted(LocalDate today) {
            return startDate != null && today.isBefore(startDate);
        }

        /** True after the batch's last day. No end date: false. */
        public boolean ended(LocalDate today) {
            return endDate != null && today.isAfter(endDate);
        }
    }

    static final List<String> BATCH_FIELDS = List.of(Constants.COURSE_ID, Constants.COURSE_BATCH_ID,
            Constants.BATCH_CREATED_BY, Constants.BATCH_COTRAINERS, Constants.BATCH_START_DATE, Constants.BATCH_END_DATE);
    static final List<String> BATCH_ATTRIBUTES_FIELDS = List.of(Constants.BATCH_ATTRIBUTES);
    /** Column read to check an enrolment. */
    static final List<String> ENROLMENT_FIELDS = List.of(Constants.ENROLMENT_ACTIVE);

    private final CassandraOperation cassandra;
    private final String keyspace;
    /** rtsapi.cassandra.enrolment-tables, in order. */
    private final List<String> enrolmentTables;

    public BatchRepositoryImpl(CassandraOperation cassandra, RtsApiSettings settings) {
        this.cassandra = cassandra;
        this.keyspace = settings.cassandra().keyspace();
        this.enrolmentTables = settings.cassandra().enrolmentTables();
    }

    public Mono<BatchView> findBatch(String programId, String batchId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.COURSE_ID, programId);
        key.put(Constants.COURSE_BATCH_ID, batchId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_COURSE_BATCH, key, BATCH_FIELDS, 1)
                .next()
                .map(BatchRepositoryImpl::toBatch);
    }

    /**
     * The enrolment tables in order (user_enrolments_v2, then user_enrolments): the first one with a row for the key
     * decides, so a later table is read only when the earlier ones have none, and an inactive v2 row is not overridden
     * by an older active one.
     */
    public Mono<Boolean> isEnrolled(String userId, String programId, String batchId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.ENROLMENT_USER_ID, userId);
        key.put(Constants.COURSE_ID, programId);
        key.put(Constants.COURSE_BATCH_ID, batchId);
        return Flux.fromIterable(enrolmentTables)
                .concatMap(table -> cassandra.getRecordsByProperties(keyspace, table, key, ENROLMENT_FIELDS, 1).take(1))
                .next()
                .map(r -> Boolean.TRUE.equals(r.get(Constants.ENROLMENT_ACTIVE)))
                .defaultIfEmpty(false);
    }

    public Mono<String> findBatchAttributes(String programId, String batchId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.COURSE_ID, programId);
        key.put(Constants.COURSE_BATCH_ID, batchId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_COURSE_BATCH, key, BATCH_ATTRIBUTES_FIELDS, 1)
                .next()
                .mapNotNull(r -> r.get(Constants.BATCH_ATTRIBUTES) instanceof String s && !s.isBlank() ? s : null);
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
