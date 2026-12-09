package com.igot.cb.rtsapi.search;

import com.fasterxml.jackson.databind.JsonNode;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

/**
 * #6 over the Elasticsearch 6.8 REST API ({@code POST /{alias}/_search}). The query is built as a JSON object: caller
 * values only ever go into term filters (no query_string, no scripts), and only the six returned fields are read.
 * Server errors and timeouts are retried; a 4xx (a bad query) is not. Either way the caller gets RTS_TRY_AGAIN and the
 * detail stays in the log.
 */
@Component
public class ElasticsearchQuestionGroupSearch implements QuestionGroupSearch, QuestionGroupLocator {

    private static final Logger log = LoggerFactory.getLogger(ElasticsearchQuestionGroupSearch.class);
    private static final int ERROR_BODY_LOG_CHARS = 300;
    /** Listed in the library: ACTIVE, and LOCKED (launched; read-only, still copyable). */
    static final List<String> LISTED_STATUSES = List.of(Constants.STATUS_ACTIVE, Constants.STATUS_LOCKED);
    static final List<String> SOURCE_FIELDS = List.of(Constants.ES_FIELD_GROUP_ID, Constants.KEY_TITLE,
            Constants.KEY_PROGRAM_ID, Constants.KEY_SESSION_ID, Constants.KEY_BATCH_ID, Constants.KEY_CREATED_BY,
            Constants.KEY_CREATED_ON, Constants.KEY_STATUS);

    private final WebClient client;
    private final RtsApiSettings.Elasticsearch cfg;

    public ElasticsearchQuestionGroupSearch(RtsApiSettings settings) {
        this.cfg = settings.elasticsearch();
        this.client = ElasticsearchClients.webClient(cfg);
    }

    @Override
    public Mono<Page> search(Query query) {
        String programId = query.programId();
        return client.post().uri(Constants.ES_SEARCH_PATH, cfg.index())
                .contentType(MediaType.APPLICATION_JSON).bodyValue(query(query))
                .retrieve().bodyToMono(JsonNode.class)
                .timeout(cfg.timeout())
                .retryWhen(Retry.backoff(cfg.retries(), Duration.ofMillis(Constants.ES_RETRY_BACKOFF_MILLIS))
                        .filter(e -> !(e instanceof WebClientResponseException w && w.getStatusCode().is4xxClientError()))
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
                .map(ElasticsearchQuestionGroupSearch::page)
                .onErrorMap(e -> !(e instanceof RtsApiException), e -> {
                    if (e instanceof WebClientResponseException w) {
                        String body = w.getResponseBodyAsString();
                        log.error("Library search failed: program={} status={} body={}", programId,
                                w.getStatusCode().value(),
                                body.length() > ERROR_BODY_LOG_CHARS ? body.substring(0, ERROR_BODY_LOG_CHARS) : body);
                    } else {
                        log.error("Library search failed: program={} error={}", programId, e.toString());
                    }
                    return RtsApiException.tryAgain();
                });
    }

    /**
     * {@code GET /{alias}/_doc/{groupId}}: the document's programId and sessionId. A missing document (404, or found
     * false) is empty; other failures are retried like a search, then RTS_TRY_AGAIN.
     */
    @Override
    public Mono<Location> locate(String groupId) {
        return client.get().uri(Constants.ES_DOC_PATH, cfg.index(), groupId)
                .retrieve().bodyToMono(JsonNode.class)
                .timeout(cfg.timeout())
                .onErrorResume(e -> e instanceof WebClientResponseException w
                        && w.getStatusCode().value() == HttpStatus.NOT_FOUND.value(), e -> Mono.empty())
                .retryWhen(Retry.backoff(cfg.retries(), Duration.ofMillis(Constants.ES_RETRY_BACKOFF_MILLIS))
                        .filter(e -> !(e instanceof WebClientResponseException w && w.getStatusCode().is4xxClientError()))
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
                .mapNotNull(ElasticsearchQuestionGroupSearch::location)
                .onErrorMap(e -> !(e instanceof RtsApiException), e -> {
                    log.error("Library lookup failed: group={} error={}", groupId, e.toString());
                    return RtsApiException.tryAgain();
                });
    }

    /** programId / sessionId of a found document; null when it is missing or lacks them. */
    static Location location(JsonNode doc) {
        if (!doc.path(Constants.ES_FOUND).asBoolean(false)) {
            return null;
        }
        JsonNode s = doc.path(Constants.ES_SOURCE);
        String programId = text(s, Constants.KEY_PROGRAM_ID);
        String sessionId = text(s, Constants.KEY_SESSION_ID);
        return programId == null || sessionId == null ? null : new Location(programId, sessionId);
    }

    /**
     * {from, size, query: {bool: {filter: [programId?, sessionId?, batchId?, status ACTIVE or LOCKED, createdBy?, createdBy in createdByAny?], must_not:
     * [exists batchId] when no batchId is asked}}, sort: [createdOn desc, groupId asc], _source: the returned fields}.
     * groupId breaks createdOn ties, so pages are stable. programId null = all programs (the service then always sets
     * createdBy).
     */
    static Map<String, Object> query(Query query) {
        List<Object> filter = new ArrayList<>();
        if (query.programId() != null) {
            filter.add(term(Constants.KEY_PROGRAM_ID, query.programId()));
        }
        if (query.sessionId() != null) {
            filter.add(term(Constants.KEY_SESSION_ID, query.sessionId()));
        }
        if (query.batchId() != null) {
            filter.add(term(Constants.KEY_BATCH_ID, query.batchId()));
        }
        filter.add(Map.of(Constants.ES_TERMS, Map.of(Constants.KEY_STATUS, LISTED_STATUSES)));
        if (query.createdBy() != null) {
            filter.add(term(Constants.KEY_CREATED_BY, query.createdBy()));
        }
        if (query.createdByAny() != null) {
            // sorted, so the same caller always sends the same query
            filter.add(Map.of(Constants.ES_TERMS, Map.of(Constants.KEY_CREATED_BY,
                    query.createdByAny().stream().sorted().toList())));
        }
        Map<String, Object> bool = new LinkedHashMap<>();
        bool.put(Constants.ES_FILTER, filter);
        if (query.batchId() == null) {
            // program-level (Content Creator) interactions only
            bool.put(Constants.ES_MUST_NOT, List.of(Map.of(Constants.ES_EXISTS,
                    Map.of(Constants.ES_FIELD, Constants.KEY_BATCH_ID))));
        }
        Map<String, Object> q = new LinkedHashMap<>();
        q.put(Constants.ES_FROM, query.from());
        q.put(Constants.ES_SIZE, query.size());
        q.put(Constants.ES_QUERY, Map.of(Constants.ES_BOOL, bool));
        q.put(Constants.ES_SORT, List.of(Map.of(Constants.KEY_CREATED_ON, Constants.ES_ORDER_DESC),
                Map.of(Constants.ES_FIELD_GROUP_ID, Constants.ES_ORDER_ASC)));
        q.put(Constants.ES_SOURCE, SOURCE_FIELDS);
        return q;
    }

    private static Map<String, Object> term(String field, String value) {
        return Map.of(Constants.ES_TERM, Map.of(field, value));
    }

    /** hits.total is a number in ES 6.x and {value} in 7.x; both are read. */
    static Page page(JsonNode response) {
        JsonNode hits = response.path(Constants.ES_HITS);
        JsonNode total = hits.path(Constants.ES_TOTAL);
        long totalCount = total.isObject() ? total.path(Constants.ES_VALUE).asLong() : total.asLong();
        List<Hit> items = new ArrayList<>();
        for (JsonNode h : hits.path(Constants.ES_HITS)) {
            JsonNode s = h.path(Constants.ES_SOURCE);
            String createdOn = text(s, Constants.KEY_CREATED_ON);
            items.add(new Hit(text(s, Constants.ES_FIELD_GROUP_ID), text(s, Constants.KEY_TITLE),
                    text(s, Constants.KEY_PROGRAM_ID), text(s, Constants.KEY_SESSION_ID), text(s, Constants.KEY_BATCH_ID),
                    text(s, Constants.KEY_CREATED_BY), instant(createdOn), text(s, Constants.KEY_STATUS)));
        }
        return new Page(totalCount, items);
    }

    /** A document's createdOn; one bad value doesn't fail the page (the item is returned without it). */
    private static Instant instant(String value) {
        if (value == null) {
            return null;
        }
        try {
            return Instant.parse(value);
        } catch (java.time.format.DateTimeParseException e) {
            log.warn("Library document has an unreadable createdOn: {}", value.length() > Constants.MAX_LOGGED_VALUE_CHARS
                    ? value.substring(0, Constants.MAX_LOGGED_VALUE_CHARS) : value);
            return null;
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? null : v.asText();
    }
}
