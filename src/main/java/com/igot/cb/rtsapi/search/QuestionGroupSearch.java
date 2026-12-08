package com.igot.cb.rtsapi.search;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import reactor.core.publisher.Mono;

/** #6 library search over the Elasticsearch alias rts_question_group (written by create / update / delete). */
public interface QuestionGroupSearch {

    /**
     * One library item: the fields the contract returns. batchId: null for a Content Creator's interaction. status:
     * ACTIVE, or LOCKED once launched (read-only; still copyable).
     */
    record Hit(String groupId, String title, String programId, String sessionId, String batchId, String createdBy,
            Instant createdOn, String status) {

        public Hit(String groupId, String title, String programId, String sessionId, String batchId, String createdBy,
                Instant createdOn) {
            this(groupId, title, programId, sessionId, batchId, createdBy, createdOn, null);
        }
    }

    /**
     * What to list (ACTIVE and LOCKED, newest first). programId: only that program's; null = all programs (callers then
     * always pass createdBy). sessionId: only that session's. batchId: that batch's interactions; null = program-level
     * ones (no batchId). createdBy: only this user's. createdByAny: only these users' (null = anyone), e.g. a program's
     * Content Creators. from / size: the page.
     */
    record Query(String programId, String sessionId, String batchId, String createdBy, Set<String> createdByAny,
            int from, int size) {

        public Query(String programId, String sessionId, String batchId, String createdBy, int from, int size) {
            this(programId, sessionId, batchId, createdBy, null, from, size);
        }
    }

    /** totalCount: all matching interactions; items: the requested page. */
    record Page(long totalCount, List<Hit> items) {
    }

    /** The interactions matching the query (see Query). Errors: RTS_TRY_AGAIN when Elasticsearch can't answer. */
    Mono<Page> search(Query query);
}
