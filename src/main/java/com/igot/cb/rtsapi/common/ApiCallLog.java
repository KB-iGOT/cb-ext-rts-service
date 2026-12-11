package com.igot.cb.rtsapi.common;

import com.igot.cb.rtsapi.auth.RequestUser;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ContentDisposition;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import reactor.core.publisher.Mono;

/**
 * Runs one REST call and writes one log line for it, so any request can be traced from its msgid (X-Request-ID):
 * <pre>
 * RTS api=api.rts.group.read msgid=… user=… programId=… groupId=… sessionId=… status=200 ms=18
 * RTS api=api.rts.group.update msgid=… user=… programId=… groupId=… status=409 err=RTS_CONFLICT errmsg="…" ms=25
 * </pre>
 * INFO for success, WARN for a 4xx (caller's error), ERROR for a 5xx. Never logs the token, the request body or
 * question text; ids are logged only when they look like ids (no log injection from path or body values).
 */
public final class ApiCallLog {

    private static final Logger log = LoggerFactory.getLogger(ApiCallLog.class);
    private static final Pattern SAFE_VALUE = Pattern.compile("[A-Za-z0-9._:@-]{1,80}");
    private static final String INVALID = "<invalid>";
    private static final String LINE = "RTS api={} msgid={} user={} {}status={}{} ms={}";
    /** Result fields worth seeing in the log line (counts and status, never content). */
    private static final String[] RESULT_FIELDS = {Constants.KEY_GROUP_ID, Constants.KEY_PROGRAM_ID,
            Constants.KEY_SESSION_ID, Constants.KEY_QUESTION_COUNT, Constants.KEY_TOTAL_COUNT, Constants.KEY_STATUS};

    private ApiCallLog() {
    }

    /**
     * caller: the token check. call: the API work for that caller. ids: what the request names (path / query ids);
     * the call may add more (e.g. programId once the body is parsed) and the result's ids and counts are added.
     */
    public static Mono<ResponseEntity<Map<String, Object>>> run(String apiId, String msgId, Map<String, Object> ids,
            Mono<RequestUser> caller, Function<RequestUser, Mono<Map<String, Object>>> call) {
        return execute(apiId, msgId, ids, caller, call, result -> {
            for (String f : RESULT_FIELDS) {
                Object v = result.get(f);
                if (v != null && !(v instanceof Map) && !(v instanceof Iterable)) {
                    ids.putIfAbsent(f, v);
                }
            }
            return ApiResponses.ok(apiId, msgId, result);
        }, error -> error);
    }

    /**
     * As {@link #run}, for an API that returns a file (e.g. a zip report): the file as an attachment, with its size in
     * the log line; errors are the JSON envelope as for every other API.
     */
    public static Mono<ResponseEntity<Object>> runFile(String apiId, String msgId, Map<String, Object> ids,
            Mono<RequestUser> caller, Function<RequestUser, Mono<ApiFile>> call) {
        return execute(apiId, msgId, ids, caller, call, file -> {
            ids.put(Constants.KEY_BYTES, file.content().length);
            return ResponseEntity.ok()
                    .contentType(MediaType.parseMediaType(file.contentType()))
                    .header(HttpHeaders.CONTENT_DISPOSITION, ContentDisposition.attachment()
                            .filename(file.fileName()).build().toString())
                    .<Object>body(file.content());
        }, error -> ResponseEntity.status(error.getStatusCode()).headers(error.getHeaders())
                .<Object>body(error.getBody()));
    }

    private static <R, B> Mono<ResponseEntity<B>> execute(String apiId, String msgId, Map<String, Object> ids,
            Mono<RequestUser> caller, Function<RequestUser, Mono<R>> call, Function<R, ResponseEntity<B>> ok,
            Function<ResponseEntity<Map<String, Object>>, ResponseEntity<B>> failed) {
        return Mono.defer(() -> {
            long start = System.nanoTime();
            AtomicReference<String> userId = new AtomicReference<>();
            return caller
                    .doOnNext(u -> userId.set(u.userId()))
                    .flatMap(call)
                    .map(result -> {
                        ResponseEntity<B> response = ok.apply(result);
                        log.info(LINE, apiId, msgId, safe(userId.get()), fields(ids), HttpStatus.OK.value(),
                                Constants.EMPTY, millis(start));
                        return response;
                    })
                    .onErrorResume(e -> {
                        ResponseEntity<Map<String, Object>> response = ApiResponses.error(apiId, msgId, e);
                        int status = response.getStatusCode().value();
                        String detail = e instanceof RtsApiException r
                                ? String.format(Constants.LOG_ERR_DETAIL, r.code(), oneLine(r.getMessage()))
                                : String.format(Constants.LOG_ERR_CODE, ErrorCodes.SERVER_ERROR);
                        if (response.getStatusCode().is5xxServerError()) {
                            log.error(LINE, apiId, msgId, safe(userId.get()), fields(ids), status, detail,
                                    millis(start));
                        } else {
                            log.warn(LINE, apiId, msgId, safe(userId.get()), fields(ids), status, detail,
                                    millis(start));
                        }
                        return Mono.just(failed.apply(response));
                    });
        });
    }

    /** A mutable ids map for {@link #run}, in the order given (name, value, name, value…). */
    public static Map<String, Object> ids(Object... nameValues) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i + 1 < nameValues.length; i += 2) {
            if (nameValues[i + 1] != null) {
                m.put(String.valueOf(nameValues[i]), nameValues[i + 1]);
            }
        }
        return m;
    }

    private static String fields(Map<String, Object> ids) {
        StringBuilder sb = new StringBuilder();
        ids.forEach((k, v) -> sb.append(k).append('=').append(safe(v)).append(' '));
        return sb.toString();
    }

    static String safe(Object value) {
        if (value == null) {
            return "-";
        }
        String s = String.valueOf(value);
        return SAFE_VALUE.matcher(s).matches() ? s : INVALID;
    }

    /** errmsg is built from our own messages; line breaks are removed anyway so one call stays one log line. */
    private static String oneLine(String message) {
        return message == null ? Constants.EMPTY : message.replace('\r', ' ').replace('\n', ' ');
    }

    private static long millis(long start) {
        return (System.nanoTime() - start) / 1_000_000;
    }
}
