package com.igot.cb.rtsapi.controller;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.igot.cb.rtsapi.auth.RequestUserResolver;
import com.igot.cb.rtsapi.common.ApiResponses;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.model.CreateGroupBody;
import com.igot.cb.rtsapi.service.QuestionGroupService;
import com.igot.cb.rtsapi.support.RateLimiter;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * #1 Create question group: {@code POST /rts/v1/question-group}. The caller comes only from
 * x-authenticated-user-token. The body is read with a size limit and parsed strictly (unknown fields, trailing data,
 * deep nesting and type coercion are refused).
 */
@RestController
public class QuestionGroupController {

    /** Field names safe to echo in an "Unknown field" message. */
    private static final java.util.regex.Pattern FIELD_NAME = java.util.regex.Pattern.compile("[A-Za-z0-9_]{1,50}");
    static final String API_CREATE = Constants.API_ID_GROUP_CREATE;
    static final String API_READ = Constants.API_ID_GROUP_READ;

    private final RequestUserResolver users;
    private final RateLimiter rateLimiter;
    private final QuestionGroupService service;
    private final ObjectMapper strict;
    private final int maxRequestBytes;

    public QuestionGroupController(RequestUserResolver users, RateLimiter rateLimiter, QuestionGroupService service,
            RtsApiSettings settings) {
        this.users = users;
        this.rateLimiter = rateLimiter;
        this.service = service;
        this.maxRequestBytes = settings.limits().maxRequestBytes();
        JsonFactory factory = JsonFactory.builder()
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .streamReadConstraints(StreamReadConstraints.builder()
                        .maxNestingDepth(settings.limits().maxJsonDepth()).build()).build();
        this.strict = JsonMapper.builder(factory)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .build();
    }

    @PostMapping(Constants.BASE_PATH_QUESTION_GROUP)
    public Mono<ResponseEntity<Map<String, Object>>> create(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        return users.resolve(token)
                .flatMap(user -> requireJson(httpRequest)
                        .then(rateLimiter.checkWrite(user.userId()))
                        .then(read(body))
                        .map(this::parse)
                        .flatMap(parsed -> service.create(user, parsed.request())))
                .map(result -> ApiResponses.ok(API_CREATE, msgId, result))
                .onErrorResume(e -> Mono.just(ApiResponses.error(API_CREATE, msgId, e)));
    }

    /**
     * #2 Read interaction: {@code GET /rts/v1/program/{programId}/question-group/{groupId}?sessionId=}. Read only, so no
     * write rate limit; ids are validated before use.
     */
    @GetMapping(Constants.PATH_GROUP_BY_ID)
    public Mono<ResponseEntity<Map<String, Object>>> read(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            @PathVariable(Constants.PATH_VAR_PROGRAM_ID) String programId,
            @PathVariable(Constants.PATH_VAR_GROUP_ID) String groupId,
            @RequestParam(name = Constants.PARAM_SESSION_ID, required = false) String sessionId) {
        String msgId = ApiResponses.msgId(requestId);
        return users.resolve(token)
                .flatMap(user -> service.read(user, programId, sessionId, groupId))
                .map(result -> ApiResponses.ok(API_READ, msgId, result))
                .onErrorResume(e -> Mono.just(ApiResponses.error(API_READ, msgId, e)));
    }

    private static Mono<Void> requireJson(ServerHttpRequest request) {
        MediaType type = request.getHeaders().getContentType();
        return type != null && MediaType.APPLICATION_JSON.isCompatibleWith(type) ? Mono.empty()
                : Mono.error(new RtsApiException(HttpStatus.UNSUPPORTED_MEDIA_TYPE, ErrorCodes.UNSUPPORTED_MEDIA_TYPE,
                        Constants.MSG_CONTENT_TYPE_JSON));
    }

    private Mono<String> read(Flux<DataBuffer> body) {
        if (body == null) {
            return Mono.error(RtsApiException.invalid(Constants.MSG_BODY_REQUIRED));
        }
        return DataBufferUtils.join(body, maxRequestBytes)
                .map(buf -> {
                    try {
                        return buf.toString(StandardCharsets.UTF_8);
                    } finally {
                        DataBufferUtils.release(buf);
                    }
                })
                .switchIfEmpty(Mono.error(RtsApiException.invalid(Constants.MSG_BODY_REQUIRED)))
                .onErrorMap(DataBufferLimitException.class, e -> new RtsApiException(HttpStatus.PAYLOAD_TOO_LARGE,
                        ErrorCodes.PAYLOAD_TOO_LARGE, String.format(Constants.MSG_BODY_TOO_LARGE, maxRequestBytes)));
    }

    private CreateGroupBody parse(String json) {
        try {
            CreateGroupBody b = strict.readValue(json, CreateGroupBody.class);
            if (b == null) {
                throw RtsApiException.invalid(String.format(Constants.VAL_REQUIRED, Constants.FIELD_REQUEST));
            }
            return b;
        } catch (RtsApiException e) {
            throw e;
        } catch (com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException e) {
            String name = e.getPropertyName();
            throw RtsApiException.invalid(name != null && FIELD_NAME.matcher(name).matches()
                    ? String.format(Constants.MSG_UNKNOWN_FIELD_NAMED, name) : Constants.MSG_UNKNOWN_FIELD);
        } catch (Exception e) {
            // no parser detail (it can echo input back)
            throw RtsApiException.invalid(Constants.MSG_MALFORMED_JSON);
        }
    }
}
