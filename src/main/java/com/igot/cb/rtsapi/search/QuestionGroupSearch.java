package com.igot.cb.rtsapi.search;

import java.time.Instant;
import java.util.List;
import reactor.core.publisher.Mono;

/** #6 library search over the Elasticsearch alias rts_question_group (written by create / update / delete). */
public interface QuestionGroupSearch {

    /** One library item: the fields the contract returns. */
    record Hit(String groupId, String title, String programId, String sessionId, String createdBy, Instant createdOn) {
    }

    /** totalCount: all matching interactions; items: the requested page. */
    record Page(long totalCount, List<Hit> items) {
    }

    /**
     * ACTIVE program-level interactions (no batchId), newest first. programId: only that program's; null = all
     * programs (callers then always pass createdBy). createdBy: only this user's when not null. Errors: RTS_TRY_AGAIN
     * when Elasticsearch can't answer.
     */
    Mono<Page> search(String programId, String createdBy, int from, int size);
}
