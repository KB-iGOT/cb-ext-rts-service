package com.igot.cb.rtsapi.controller;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.igot.cb.rtsapi.auth.RequestUserResolver;
import com.igot.cb.rtsapi.common.ApiCallLog;
import com.igot.cb.rtsapi.common.ApiResponses;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.model.CopyGroupBody;
import com.igot.cb.rtsapi.model.CreateGroupBody;
import com.igot.cb.rtsapi.model.ReadGroupBody;
import com.igot.cb.rtsapi.model.SearchGroupBody;
import com.igot.cb.rtsapi.model.PatchGroupBody;
import com.igot.cb.rtsapi.model.UpdateGroupBody;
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
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Question groups: #1 Create {@code POST /rts/v1/question-group}; #2 Read, #3 Update, #4 Delete on
 * {@code /rts/v1/program/{programId}/question-group/{groupId}} (GET / PUT / DELETE); #5 Copy
 * {@code POST /rts/v1/question-group/copy}; #6 Search {@code POST /rts/v1/question-group/search}. Every call writes one log line (ApiCallLog). The caller comes only from
 * x-authenticated-user-token. Request bodies are read with a size limit and parsed strictly (unknown fields, trailing
 * data, deep nesting and type coercion are refused). Writes (create, update, delete, copy) are rate limited per user.
 */
@RestController
public class QuestionGroupController {

    /** Field names safe to echo in an "Unknown field" message. */
    private static final java.util.regex.Pattern FIELD_NAME = java.util.regex.Pattern.compile("[A-Za-z0-9_]{1,50}");
    static final String API_CREATE = Constants.API_ID_GROUP_CREATE;
    static final String API_READ = Constants.API_ID_GROUP_READ;
    static final String API_UPDATE = Constants.API_ID_GROUP_UPDATE;
    static final String API_PATCH = Constants.API_ID_GROUP_PATCH;
    static final String API_DELETE = Constants.API_ID_GROUP_DELETE;
    static final String API_SEARCH = Constants.API_ID_GROUP_SEARCH;
    static final String API_COPY = Constants.API_ID_GROUP_COPY;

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

    @PostMapping(Constants.PATH_QUESTION_GROUP)
    public Mono<ResponseEntity<Map<String, Object>>> create(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids();
        return ApiCallLog.run(API_CREATE, msgId, ids, users.resolve(token), user -> requireJson(httpRequest)
                .then(rateLimiter.checkWrite(user.userId()))
                .then(read(body))
                .map(json -> parse(json, CreateGroupBody.class))
                .doOnNext(parsed -> logIds(ids, parsed.request() == null ? null : parsed.request().programId(),
                        parsed.request() == null ? null : parsed.request().sessionId()))
                .flatMap(parsed -> service.create(user, parsed.request())));
    }

    /**
     * #2 Read interaction: {@code POST /rts/v1/question-group/read} with
     * {@code {"request": {programId, sessionId, rtsQuestionGroupId}}}. Read only, so no write rate limit; ids are
     * validated before use.
     */
    @PostMapping(Constants.PATH_QUESTION_GROUP_READ)
    public Mono<ResponseEntity<Map<String, Object>>> read(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids();
        return ApiCallLog.run(API_READ, msgId, ids, users.resolve(token), user -> requireJson(httpRequest)
                .then(read(body))
                .map(json -> parse(json, ReadGroupBody.class))
                .flatMap(parsed -> {
                    ReadGroupBody.Request r = parsed.request() == null
                            ? new ReadGroupBody.Request(null, null, null, null) : parsed.request();
                    logIds(ids, r.programId(), r.sessionId());
                    if (r.groupId() != null) {
                        ids.put(Constants.KEY_GROUP_ID, r.groupId());
                    }
                    if (r.batchId() != null) {
                        ids.put(Constants.KEY_BATCH_ID, r.batchId());
                    }
                    return service.read(user, r.programId(), r.sessionId(), r.batchId(), r.groupId());
                }));
    }

    /**
     * #3 Update interaction (full question list): {@code PUT /rts/v1/program/{programId}/question-group/{groupId}}
     * with {@code {"request": {sessionId, updatedOn, title, description, questions}}}.
     */
    @PutMapping(Constants.PATH_PROGRAM_QUESTION_GROUP)
    public Mono<ResponseEntity<Map<String, Object>>> update(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            @PathVariable(Constants.KEY_PROGRAM_ID) String programId,
            @PathVariable(Constants.KEY_GROUP_ID) String groupId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids(Constants.KEY_PROGRAM_ID, programId, Constants.KEY_GROUP_ID, groupId);
        return ApiCallLog.run(API_UPDATE, msgId, ids, users.resolve(token), user -> requireJson(httpRequest)
                .then(rateLimiter.checkWrite(user.userId()))
                .then(read(body))
                .map(json -> parse(json, UpdateGroupBody.class))
                .doOnNext(parsed -> logIds(ids, null, parsed.request() == null ? null : parsed.request().sessionId()))
                .flatMap(parsed -> service.update(user, programId, groupId, parsed.request())));
    }

    /**
     * #3a Partial update: {@code PATCH /rts/v1/program/{programId}/question-group/{rtsQuestionGroupId}} with
     * {@code {"request": {sessionId, updatedOn, title?, description?, updateQuestions?, addQuestions?,
     * removeQuestionIds?}}}. Edited questions keep their questionId; a write, so rate limited like update.
     */
    @PatchMapping(Constants.PATH_PROGRAM_QUESTION_GROUP)
    public Mono<ResponseEntity<Map<String, Object>>> patch(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            @PathVariable(Constants.KEY_PROGRAM_ID) String programId,
            @PathVariable(Constants.KEY_GROUP_ID) String groupId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids(Constants.KEY_PROGRAM_ID, programId, Constants.KEY_GROUP_ID, groupId);
        return ApiCallLog.run(API_PATCH, msgId, ids, users.resolve(token), user -> requireJson(httpRequest)
                .then(rateLimiter.checkWrite(user.userId()))
                .then(read(body))
                .map(json -> parse(json, PatchGroupBody.class))
                .doOnNext(parsed -> logIds(ids, null, parsed.request() == null ? null : parsed.request().sessionId()))
                .flatMap(parsed -> service.patch(user, programId, groupId, parsed.request())));
    }

    /**
     * #4 Delete interaction (soft): {@code DELETE /rts/v1/program/{programId}/question-group/{groupId}?sessionId=}.
     * sessionId is not marked required here so that a missing one is reported in the RTS envelope by the service.
     */
    @DeleteMapping(Constants.PATH_PROGRAM_QUESTION_GROUP)
    public Mono<ResponseEntity<Map<String, Object>>> delete(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            @PathVariable(Constants.KEY_PROGRAM_ID) String programId,
            @PathVariable(Constants.KEY_GROUP_ID) String groupId,
            @RequestParam(name = Constants.KEY_SESSION_ID, required = false) String sessionId) {
        String msgId = ApiResponses.msgId(requestId);
        return ApiCallLog.run(API_DELETE, msgId, ApiCallLog.ids(Constants.KEY_PROGRAM_ID, programId,
                Constants.KEY_GROUP_ID, groupId, Constants.KEY_SESSION_ID, sessionId), users.resolve(token),
                user -> rateLimiter.checkWrite(user.userId())
                        .then(service.delete(user, programId, sessionId, groupId)));
    }

    /**
     * #6 Search interactions (library): {@code POST /rts/v1/question-group/search} with
     * {@code {"request": {programId, filters: {createdBy: userId}, page, limit}}}. Read only, so no write rate limit;
     * the page size is capped by the validator.
     */
    @PostMapping(Constants.PATH_QUESTION_GROUP_SEARCH)
    public Mono<ResponseEntity<Map<String, Object>>> search(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids();
        return ApiCallLog.run(API_SEARCH, msgId, ids, users.resolve(token), user -> requireJson(httpRequest)
                .then(read(body))
                .map(json -> parse(json, SearchGroupBody.class))
                .doOnNext(parsed -> logIds(ids, parsed.request() == null ? null : parsed.request().programId(), null))
                .flatMap(parsed -> service.search(user, parsed.request())));
    }

    /**
     * #5 Copy interaction: {@code POST /rts/v1/question-group/copy} with
     * {@code {"request": {programId, sessionId, groupId, target: {programId, sessionId, batchId}, title}}}. A write, so
     * rate limited like create. The log line names the source as sourceGroupId; the new groupId comes from the result.
     */
    @PostMapping(Constants.PATH_QUESTION_GROUP_COPY)
    public Mono<ResponseEntity<Map<String, Object>>> copy(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids();
        return ApiCallLog.run(API_COPY, msgId, ids, users.resolve(token), user -> requireJson(httpRequest)
                .then(rateLimiter.checkWrite(user.userId()))
                .then(read(body))
                .map(json -> parse(json, CopyGroupBody.class))
                .doOnNext(parsed -> {
                    if (parsed.request() != null) {
                        logIds(ids, parsed.request().programId(), null);
                        if (parsed.request().groupId() != null) {
                            ids.put(Constants.KEY_SOURCE_GROUP_ID, parsed.request().groupId());
                        }
                    }
                })
                .flatMap(parsed -> service.copy(user, parsed.request())));
    }

    /** Ids from a request body for the request log line (ApiCallLog logs only values that look like ids). */
    private static void logIds(Map<String, Object> ids, String programId, String sessionId) {
        if (programId != null) {
            ids.put(Constants.KEY_PROGRAM_ID, programId);
        }
        if (sessionId != null) {
            ids.put(Constants.KEY_SESSION_ID, sessionId);
        }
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

    private <T> T parse(String json, Class<T> type) {
        try {
            T b = strict.readValue(json, type);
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
