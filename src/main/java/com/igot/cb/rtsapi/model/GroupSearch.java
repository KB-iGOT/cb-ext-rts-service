package com.igot.cb.rtsapi.model;

/**
 * A validated #6 search. programId null = all programs (the service then limits it to the caller's own interactions).
 * createdBy = only that user's interactions (null = all of the program). sessionId = only that session's. batchId =
 * that batch's interactions (null = program-level ones). sessionId and batchId are only set with a programId.
 */
public record GroupSearch(String programId, String createdBy, String sessionId, String batchId, int page, int limit) {

    /** Index of the first item (Elasticsearch "from"). */
    public int from() {
        return page * limit;
    }
}
