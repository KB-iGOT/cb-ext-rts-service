package com.igot.cb.rtsapi.search;

import java.time.Instant;
import java.util.List;
import reactor.core.publisher.Mono;

/** #6 library search over the Elasticsearch alias rts_question_group (written by create / update / delete). */
public interface QuestionGroupSearch {

    /** One library item: the fields the contract returns. batchId: null for a Content Creator's interaction. */
    record Hit(String groupId, String title, String programId, String sessionId, String batchId, String createdBy,
            Instant createdOn) {
    }

    /**
     * What to list (ACTIVE only, newest first). programId: only that program's; null = all programs (callers then
     * always pass createdBy). sessionId: only that session's. batchId: that batch's interactions; null = program-level
     * ones (no batchId). createdBy: only this user's. from / size: the page.
     */
    record Query(String programId, String sessionId, String batchId, String createdBy, int from, int size) {
    }

    /** totalCount: all matching interactions; items: the requested page. */
    record Page(long totalCount, List<Hit> items) {
    }

    /** The interactions matching the query (see Query). Errors: RTS_TRY_AGAIN when Elasticsearch can't answer. */
    Mono<Page> search(Query query);
}
