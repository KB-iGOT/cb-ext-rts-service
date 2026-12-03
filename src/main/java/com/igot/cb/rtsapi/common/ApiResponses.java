package com.igot.cb.rtsapi.common;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * The platform response envelope used by the iGOT REST APIs:
 * {@code {id, ver, ts, params: {resmsgid, msgid, status, err, errmsg}, responseCode, result}}.
 */
public final class ApiResponses {

    private static final Logger log = LoggerFactory.getLogger(ApiResponses.class);
    private static final Pattern MSG_ID = Pattern.compile("[A-Za-z0-9._:-]{1,64}");

    private ApiResponses() {
    }

    /** The caller's X-Request-ID if it is a safe value, else a new id. Echoed as params.msgid and used in logs. */
    public static String msgId(String requestId) {
        return requestId != null && MSG_ID.matcher(requestId).matches() ? requestId : UUID.randomUUID().toString();
    }

    public static ResponseEntity<Map<String, Object>> ok(String apiId, String msgId, Map<String, Object> result) {
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON)
                .body(envelope(apiId, msgId, Constants.PARAMS_SUCCESSFUL, null, null, Constants.RESPONSE_CODE_OK, result));
    }

    /** Known errors keep their code and message; anything else becomes a generic 500 with no detail. */
    public static ResponseEntity<Map<String, Object>> error(String apiId, String msgId, Throwable e) {
        HttpStatus status;
        String code;
        String message;
        if (e instanceof RtsApiException r) {
            status = r.status();
            code = r.code();
            message = r.getMessage();
        } else {
            log.error("Unexpected error in {} msgid={}", apiId, msgId, e);
            status = HttpStatus.INTERNAL_SERVER_ERROR;
            code = ErrorCodes.SERVER_ERROR;
            message = Constants.MSG_SERVER_ERROR;
        }
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON)
                .body(envelope(apiId, msgId, Constants.PARAMS_FAILED, code, message, responseCode(status), Map.of()));
    }

    private static Map<String, Object> envelope(String apiId, String msgId, String status, String err, String errmsg,
            String responseCode, Map<String, Object> result) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put(Constants.KEY_RESMSGID, UUID.randomUUID().toString());
        params.put(Constants.KEY_MSGID, msgId);
        params.put(Constants.KEY_STATUS, status);
        params.put(Constants.KEY_ERR, err);
        params.put(Constants.KEY_ERRMSG, errmsg);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put(Constants.KEY_ID, apiId);
        body.put(Constants.KEY_VER, Constants.API_VERSION);
        body.put(Constants.KEY_TS, Instant.now().truncatedTo(ChronoUnit.MILLIS).toString());
        body.put(Constants.KEY_PARAMS, params);
        body.put(Constants.KEY_RESPONSE_CODE, responseCode);
        body.put(Constants.KEY_RESULT, result);
        return body;
    }

    private static String responseCode(HttpStatus status) {
        return switch (status) {
            case UNAUTHORIZED -> Constants.RESPONSE_CODE_UNAUTHORIZED;
            case FORBIDDEN -> Constants.RESPONSE_CODE_FORBIDDEN;
            case NOT_FOUND -> Constants.RESPONSE_CODE_NOT_FOUND;
            default -> status.is4xxClientError() ? Constants.RESPONSE_CODE_CLIENT_ERROR
                    : Constants.RESPONSE_CODE_SERVER_ERROR;
        };
    }
}
