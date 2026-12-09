package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.common.Constants;
import java.time.LocalDate;
import java.util.List;
import reactor.core.publisher.Mono;

/** Batches of a program (sunbird_courses.course_batch, owned by course-service; RTS only reads it). */
public interface BatchRepository {

    /**
     * A batch as RTS needs it for access checks. programId = course_batch.courseid. startDate / endDate: the batch's
     * first and last day (course_batch.start_date / end_date as days in {@link Constants#BATCH_ZONE}); null if not set.
     * Running = between the two, both days included. course_batch.status is not used: course-service updates it from
     * the dates by a scheduled job, so it can be a day late.
     */
    record BatchView(String programId, String batchId, String createdBy, List<String> coTrainers, LocalDate startDate,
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

    /** The batch with this id in this program; empty when there is none (also when it belongs to another program). */
    Mono<BatchView> findBatch(String programId, String batchId);

    /**
     * True when the user has an active enrolment in this batch of this program (rtsapi.cassandra.enrolment-tables:
     * user_enrolments_v2, then user_enrolments; key (userid, courseid, batchid); active = true). Errors: RTS_TRY_AGAIN.
     */
    Mono<Boolean> isEnrolled(String userId, String programId, String batchId);

    /**
     * The batch's batch_attributes JSON (sessionDetails_v2 among it); empty when the batch or the column is missing. Read
     * only where a linked interaction is looked up, as the value can be large. Errors: RTS_TRY_AGAIN.
     */
    Mono<String> findBatchAttributes(String programId, String batchId);
}
