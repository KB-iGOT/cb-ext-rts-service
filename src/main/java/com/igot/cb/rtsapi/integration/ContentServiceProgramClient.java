package com.igot.cb.rtsapi.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.net.URI;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import org.springframework.web.util.UriBuilder;
import reactor.core.publisher.Mono;

/**
 * Programs from content-service's content read ({@code GET /content/v4/read/{id}?fields=..}, published version, or the
 * draft when never published): one light read of the program, and one of the session when asked. Uncached: the
 * question-group APIs use it as they need the current sessionResources; LAUNCH / JOIN / reports use
 * {@link CachedProgramClient}.
 */
@Primary
@Component
public class ContentServiceProgramClient implements ProgramClient, ContentReader {

    private static final Logger log = LoggerFactory.getLogger(ContentServiceProgramClient.class);

    private final WebClient webClient;
    private final RtsApiSettings.ContentService contentServiceConfig;
    private final ObjectMapper objectMapper;

    public ContentServiceProgramClient(RtsApiSettings settings, ObjectMapper objectMapper) {
        this.contentServiceConfig = settings.contentService();
        this.objectMapper = objectMapper;
        this.webClient = WebClient.builder().baseUrl(contentServiceConfig.baseUrl())
                .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(contentServiceConfig.maxResponseSize()))
                .build();
    }

    @Override
    public Mono<ProgramView> readProgram(String programId, String sessionId) {
        return ContentRead.readProgram(this, objectMapper, programId, sessionId);
    }

    @Override
    public Mono<JsonNode> readProgramContent(String programId) {
        return readContent(programId, Constants.CONTENT_PROGRAM_FIELDS)
                .filter(content -> !Constants.CONTENT_STATUS_RETIRED.equalsIgnoreCase(
                        content.path(Constants.CONTENT_STATUS).asText()))
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_PROGRAM_NOT_FOUND)));
    }

    @Override
    public Mono<JsonNode> readSessionContent(String sessionId) {
        return readContent(sessionId, Constants.CONTENT_SESSION_FIELDS);
    }

    /** result.content of the read when its identifier is id; empty when content-service has no such content. */
    private Mono<JsonNode> readContent(String contentId, String fields) {
        return webClient.get().uri(uriBuilder -> readUri(uriBuilder, contentId, fields))
                .accept(MediaType.APPLICATION_JSON)
                .retrieve().bodyToMono(JsonNode.class)
                .timeout(contentServiceConfig.timeout())
                .map(responseBody -> responseBody.path(Constants.CONTENT_RESULT).path(Constants.CONTENT_CONTENT))
                .filter(content -> content.isObject()
                        && contentId.equals(content.path(Constants.CONTENT_IDENTIFIER).asText()))
                .onErrorResume(WebClientResponseException.class,
                        error -> error.getStatusCode().value() == HttpStatus.NOT_FOUND.value()
                                ? Mono.empty() : Mono.error(error))
                .onErrorMap(error -> !(error instanceof RtsApiException), error -> {
                    log.warn("Content read failed for {}: {}", contentId, error.toString());
                    return RtsApiException.tryAgain();
                });
    }

    private URI readUri(UriBuilder uriBuilder, String contentId, String fields) {
        return uriBuilder.path(contentServiceConfig.readPath())
                .queryParam(Constants.CONTENT_PARAM_FIELDS, fields).build(contentId);
    }
}
