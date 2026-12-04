package com.igot.cb.rtsapi.model;

/**
 * A validated #6 search. programId null = all programs (the service then limits it to the caller's own interactions).
 * createdBy = only that user's interactions (null = all of the program).
 */
public record GroupSearch(String programId, String createdBy, int page, int limit) {

    /** Index of the first item (Elasticsearch "from"). */
    public int from() {
        return page * limit;
    }
}
