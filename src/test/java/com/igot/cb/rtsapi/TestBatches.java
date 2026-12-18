package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import java.time.LocalDate;
import java.util.List;

/** Batches for tests, with dates around today (in the batch zone): running, not started yet, or ended. */
public final class TestBatches {

    private TestBatches() {
    }

    public static LocalDate today() {
        return LocalDate.now(Constants.BATCH_ZONE);
    }

    /** Started yesterday, ends tomorrow. */
    public static BatchView running(String programId, String batchId, String createdBy, List<String> coTrainers) {
        return new BatchView(programId, batchId, createdBy, coTrainers, today().minusDays(1), today().plusDays(1));
    }

    /** Starts tomorrow. */
    public static BatchView upcoming(String programId, String batchId, String createdBy, List<String> coTrainers) {
        return new BatchView(programId, batchId, createdBy, coTrainers, today().plusDays(1), today().plusDays(5));
    }

    /** Ended yesterday. */
    public static BatchView ended(String programId, String batchId, String createdBy, List<String> coTrainers) {
        return new BatchView(programId, batchId, createdBy, coTrainers, today().minusDays(5), today().minusDays(1));
    }
}
