package com.igot.cb.rtsapi.search;

import java.time.Instant;
import reactor.core.publisher.Mono;

/** The library index (Elasticsearch alias rts_question_group). Cassandra stays the source of truth. */
public interface QuestionGroupIndexer {

    /**
     * One library document; field names match the index mapping (rts_question_group_v1, dynamic: strict). batchId: null
     * for a Content Creator's interaction (the library lists only those).
     */
    record GroupDocument(String groupId, String programId, String sessionId, String batchId, String title,
            String description, String status, String createdBy, Instant createdOn, Instant updatedOn) {
    }

    /** Writes (or replaces) the document. Never fails: errors are retried, then logged for the re-index job. */
    Mono<Void> index(GroupDocument doc);
}
