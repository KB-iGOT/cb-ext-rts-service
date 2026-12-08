package com.igot.cb.rtsapi.integration;

import com.igot.cb.rtsapi.common.Constants;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

/**
 * Program hierarchy from content-service ({@code GET /content/v3/hierarchy/{id}?mode=edit}). The base URL comes from
 * configuration only; the program id is pattern-checked by the caller before it reaches the path, and is passed as
 * a URI variable (encoded), so no request value can change the target host or path. Primary: the question-group APIs
 * read it directly; LAUNCH / JOIN go through CachedProgramClient.
 */
@Component
@Primary
public class ContentServiceProgramClient implements ProgramClient {

    private static final Logger log = LoggerFactory.getLogger(ContentServiceProgramClient.class);

    private final WebClient client;
    private final RtsApiSettings.ContentService cfg;
    private final ObjectMapper mapper;

    public ContentServiceProgramClient(RtsApiSettings settings, ObjectMapper mapper) {
        this.cfg = settings.contentService();
        this.mapper = mapper;
        this.client = WebClient.builder().baseUrl(cfg.baseUrl())
                .codecs(c -> c.defaultCodecs().maxInMemorySize(cfg.maxResponseSize())).build();
    }

    @Override
    public Mono<ProgramView> readDraftHierarchy(String programId) {
        return client.get().uri(cfg.hierarchyPath(), programId).accept(MediaType.APPLICATION_JSON)
                .retrieve().bodyToMono(JsonNode.class)
                .timeout(cfg.timeout())
                .flatMap(body -> {
                    JsonNode content = body.path(Constants.CONTENT_RESULT).path(Constants.CONTENT_CONTENT);
                    if (!content.isObject() || !programId.equals(content.path(Constants.CONTENT_IDENTIFIER).asText())) {
                        return Mono.error(RtsApiException.notFound(Constants.MSG_PROGRAM_NOT_FOUND));
                    }
                    ProgramView program = ProgramView.of(content, mapper);
                    return program.isRetired() ? Mono.error(RtsApiException.notFound(Constants.MSG_PROGRAM_NOT_FOUND))
                            : Mono.just(program);
                })
                .onErrorMap(e -> !(e instanceof RtsApiException), e -> {
                    if (e instanceof WebClientResponseException w && w.getStatusCode().value() == HttpStatus.NOT_FOUND.value()) {
                        return RtsApiException.notFound(Constants.MSG_PROGRAM_NOT_FOUND);
                    }
                    log.warn("Program hierarchy read failed for {}: {}", programId, e.toString());
                    return RtsApiException.tryAgain();
                });
    }
}
