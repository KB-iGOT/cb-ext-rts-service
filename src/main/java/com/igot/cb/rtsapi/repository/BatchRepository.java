package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.common.Constants;
import java.util.List;
import reactor.core.publisher.Mono;

/** Batches of a program (sunbird_courses.course_batch, owned by course-service; RTS only reads it). */
public interface BatchRepository {

    /**
     * A batch as RTS needs it for access checks. programId = course_batch.courseid. status: 0 upcoming, 1 ongoing,
     * 2 completed (null if not set).
     */
    record BatchView(String programId, String batchId, String createdBy, List<String> coTrainers, Integer status) {

        public BatchView {
            coTrainers = coTrainers == null ? List.of() : List.copyOf(coTrainers);
        }

        /** True once course-service has marked the batch completed. */
        public boolean closed() {
            return status != null && status == Constants.BATCH_STATUS_COMPLETED;
        }
    }

    /** The batch with this id in this program; empty when there is none (also when it belongs to another program). */
    Mono<BatchView> findBatch(String programId, String batchId);
}
