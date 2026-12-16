package com.igot.cb.websocket.auth;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.websocket.common.RtsError;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

/**
 * The connect API's response envelope. Unlike the shared ApiResponses, an error's responseCode is its RTS error code
 * (clients already read it), so the connect API keeps its own envelope.
 */
final class LiveInteractionConnectResponses {

    private LiveInteractionConnectResponses() {
    }

    static ResponseEntity<Map<String, Object>> ok(String msgId, Map<String, Object> result) {
        return ResponseEntity.ok(envelope(msgId, null, null, result));
    }

    static ResponseEntity<Map<String, Object>> error(RtsError error, String msgId) {
        String errorCode = Constants.ERR_UNAUTHENTICATED.equals(error.code) ? ErrorCodes.UNAUTHORIZED : error.code;
        return ResponseEntity.status(httpStatusFor(errorCode))
                .body(envelope(msgId, errorCode, error.getMessage(), null));
    }

    private static HttpStatus httpStatusFor(String errorCode) {
        return switch (errorCode) {
            case ErrorCodes.UNAUTHORIZED -> HttpStatus.UNAUTHORIZED;
            case ErrorCodes.FORBIDDEN, ErrorCodes.NOT_ENROLLED -> HttpStatus.FORBIDDEN;
            case ErrorCodes.NOT_FOUND -> HttpStatus.NOT_FOUND;
            case ErrorCodes.SESSION_NOT_LIVE, ErrorCodes.BATCH_CLOSED,
                    ErrorCodes.BATCH_NOT_STARTED, ErrorCodes.GROUP_DELETED, ErrorCodes.CONFLICT -> HttpStatus.CONFLICT;
            case ErrorCodes.TRY_AGAIN -> HttpStatus.SERVICE_UNAVAILABLE;
            case ErrorCodes.TOO_MANY_REQUESTS -> HttpStatus.TOO_MANY_REQUESTS;
            default -> HttpStatus.BAD_REQUEST;
        };
    }

    /** errorCode null means success. */
    private static Map<String, Object> envelope(String msgId, String errorCode, String errorMessage,
            Map<String, Object> result) {
        boolean success = errorCode == null;
        Map<String, Object> params = new LinkedHashMap<>();
        params.put(Constants.KEY_RESMSGID, UUID.randomUUID().toString());
        params.put(Constants.KEY_MSGID, msgId);
        params.put(Constants.KEY_STATUS, success ? Constants.PARAMS_SUCCESSFUL : Constants.PARAMS_FAILED);
        params.put(Constants.KEY_ERR, errorCode);
        params.put(Constants.KEY_ERRMSG, errorMessage);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put(Constants.KEY_ID, Constants.API_ID_CONNECT);
        response.put(Constants.KEY_VER, Constants.API_VERSION);
        response.put(Constants.KEY_TS, Instant.now().toString());
        response.put(Constants.KEY_PARAMS, params);
        response.put(Constants.KEY_RESPONSE_CODE, success ? Constants.RESPONSE_CODE_OK : errorCode);
        response.put(Constants.KEY_RESULT, result == null ? Map.of() : result);
        return response;
    }
}
