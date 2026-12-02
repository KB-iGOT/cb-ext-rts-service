package com.igot.cb.rtsapi.search;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

/**
 * Library documents over the Elasticsearch 6.8 REST API ({@code PUT /{alias}/_doc/{groupId}}). Uses WebClient, not
 * a client library: Spring's Elasticsearch client speaks the 8.x protocol only.
 */
@Component
public class ElasticsearchQuestionGroupIndexer implements QuestionGroupIndexer {

    private static final Logger log = LoggerFactory.getLogger(ElasticsearchQuestionGroupIndexer.class);

    private final WebClient client;
    private final RtsApiSettings.Elasticsearch cfg;

    public ElasticsearchQuestionGroupIndexer(RtsApiSettings settings) {
        this.cfg = settings.elasticsearch();
        WebClient.Builder b = WebClient.builder().baseUrl(cfg.baseUrl());
        if (cfg.username() != null && !cfg.username().isBlank()) {
            b.defaultHeaders(h -> h.setBasicAuth(cfg.username(), cfg.password() == null ? Constants.EMPTY : cfg.password()));
        }
        this.client = b.build();
    }

    @Override
    public Mono<Void> index(GroupDocument d) {
        return client.put().uri(Constants.ES_DOC_PATH, cfg.index(), d.groupId())
                .contentType(MediaType.APPLICATION_JSON).bodyValue(source(d))
                .retrieve().toBodilessEntity()
                .timeout(cfg.timeout())
                .retryWhen(Retry.backoff(cfg.retries(), Duration.ofMillis(200)))
                .then()
                .onErrorResume(e -> {
                    log.error("Library index write failed for group {} (re-index needed): {}", d.groupId(),
                            e.toString());
                    return Mono.empty();
                });
    }

    static Map<String, Object> source(GroupDocument d) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_GROUP_ID, d.groupId());
        m.put(Constants.KEY_PROGRAM_ID, d.programId());
        m.put(Constants.KEY_SESSION_ID, d.sessionId());
        m.put(Constants.KEY_BATCH_ID, d.batchId());
        m.put(Constants.KEY_TITLE, d.title());
        m.put(Constants.KEY_DESCRIPTION, d.description());
        m.put(Constants.KEY_STATUS, d.status());
        m.put(Constants.KEY_CREATED_BY, d.createdBy());
        m.put(Constants.KEY_CREATED_ON, d.createdOn().toString());
        m.put(Constants.KEY_UPDATED_ON, d.updatedOn().toString());
        return m;
    }
}
