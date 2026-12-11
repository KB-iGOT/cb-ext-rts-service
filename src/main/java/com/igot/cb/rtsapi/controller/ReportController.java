package com.igot.cb.rtsapi.controller;

import com.igot.cb.rtsapi.auth.RequestUserResolver;
import com.igot.cb.rtsapi.common.ApiCallLog;
import com.igot.cb.rtsapi.common.ApiResponses;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.model.ReportBody;
import com.igot.cb.rtsapi.model.ReportRespondentsBody;
import com.igot.cb.rtsapi.model.ReportSummaryBody;
import com.igot.cb.rtsapi.service.ReportService;
import com.igot.cb.rtsapi.service.ReportService.RunKey;
import com.igot.cb.rtsapi.support.RateLimiter;
import java.util.Map;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Reports of an ended run, all with {@code {"request": {programId, batchId, sessionId, rtsQuestionGroupId, …}}} (where
 * it ran, as for connect):
 * <ul>
 * <li>{@code POST /rts/v1/live-interaction/report} + reportType RESPONDENTS | QUESTION_RESULTS: that CSV file
 * (text/csv, attachment rts_{batchId}_{rtsQuestionGroupId}_respondents.csv / _question_results.csv).</li>
 * <li>{@code POST /rts/v1/live-interaction/report/summary}: the Reports tab's question cards (JSON envelope).</li>
 * <li>{@code POST /rts/v1/live-interaction/report/respondents} + questionId, optionId? or word?: "Who responded"
 * (JSON envelope).</li>
 * </ul>
 * Errors: the JSON envelope (400, 401, 403, 404, 409 RTS_SESSION_NOT_ENDED, 503). Under /rts/v1/live-interaction, so
 * the Kong route of connect covers them. Read only, so no write rate limit; each call reads a run's answers, so they
 * share a per-user read limit (rtsapi.rate-limit.report-reads-per-minute, 429).
 */
@RestController
public class ReportController {

    private final RequestUserResolver users;
    private final RateLimiter rateLimiter;
    private final ReportService service;
    private final JsonBodies bodies;

    public ReportController(RequestUserResolver users, RateLimiter rateLimiter, ReportService service,
            RtsApiSettings settings) {
        this.users = users;
        this.rateLimiter = rateLimiter;
        this.service = service;
        this.bodies = new JsonBodies(settings);
    }

    /** Download one CSV file. */
    @PostMapping(Constants.PATH_REPORT)
    public Mono<ResponseEntity<Object>> download(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids();
        return ApiCallLog.runFile(Constants.API_ID_REPORT, msgId, ids, users.resolve(token),
                user -> rateLimiter.checkReportRead(user.userId())
                        .then(bodies.read(httpRequest, body, ReportBody.class))
                        .flatMap(parsed -> {
                            ReportBody.Request r = parsed.request() != null ? parsed.request()
                                    : new ReportBody.Request(null, null, null, null, null);
                            RunKey key = new RunKey(r.programId(), r.batchId(), r.sessionId(), r.groupId());
                            logIds(ids, key);
                            if (r.reportType() != null) {
                                ids.put(Constants.KEY_REPORT_TYPE, r.reportType());
                            }
                            return service.csv(user, key, r.reportType());
                        }));
    }

    /** The Reports tab. */
    @PostMapping(Constants.PATH_REPORT_SUMMARY)
    public Mono<ResponseEntity<Map<String, Object>>> summary(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids();
        return ApiCallLog.run(Constants.API_ID_REPORT_SUMMARY, msgId, ids, users.resolve(token),
                user -> rateLimiter.checkReportRead(user.userId())
                        .then(bodies.read(httpRequest, body, ReportSummaryBody.class))
                        .flatMap(parsed -> {
                            ReportSummaryBody.Request r = parsed.request() != null ? parsed.request()
                                    : new ReportSummaryBody.Request(null, null, null, null);
                            RunKey key = new RunKey(r.programId(), r.batchId(), r.sessionId(), r.groupId());
                            logIds(ids, key);
                            return service.summary(user, key);
                        }));
    }

    /** "Who responded" of one question card. */
    @PostMapping(Constants.PATH_REPORT_RESPONDENTS)
    public Mono<ResponseEntity<Map<String, Object>>> respondents(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String token,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            ServerHttpRequest httpRequest,
            @RequestBody(required = false) Flux<DataBuffer> body) {
        String msgId = ApiResponses.msgId(requestId);
        Map<String, Object> ids = ApiCallLog.ids();
        return ApiCallLog.run(Constants.API_ID_REPORT_RESPONDENTS, msgId, ids, users.resolve(token),
                user -> rateLimiter.checkReportRead(user.userId())
                        .then(bodies.read(httpRequest, body, ReportRespondentsBody.class))
                        .flatMap(parsed -> {
                            ReportRespondentsBody.Request r = parsed.request() != null ? parsed.request()
                                    : new ReportRespondentsBody.Request(null, null, null, null, null, null, null);
                            RunKey key = new RunKey(r.programId(), r.batchId(), r.sessionId(), r.groupId());
                            logIds(ids, key);
                            ids.putAll(ApiCallLog.ids(Constants.KEY_QUESTION_ID, r.questionId(),
                                    Constants.KEY_OPTION_ID, r.optionId()));
                            return service.respondents(user, key, r.questionId(), r.optionId(), r.word());
                        }));
    }

    /** The ids for the request log line (ApiCallLog logs only values that look like ids). */
    private static void logIds(Map<String, Object> ids, RunKey key) {
        ids.putAll(ApiCallLog.ids(Constants.KEY_PROGRAM_ID, key.programId(), Constants.KEY_BATCH_ID, key.batchId(),
                Constants.KEY_SESSION_ID, key.sessionId(), Constants.KEY_GROUP_ID, key.groupId()));
    }
}
