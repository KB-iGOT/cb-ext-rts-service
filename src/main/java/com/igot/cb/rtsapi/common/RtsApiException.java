package com.igot.cb.rtsapi.common;

import org.springframework.http.HttpStatus;

/**
 * A REST call that can't be done. code goes to params.err, the message to params.errmsg, so the message must be safe
 * to show to the caller (no stack traces, queries, hosts or other users' data).
 */
public class RtsApiException extends RuntimeException {

    private final HttpStatus status;
    private final String code;

    public RtsApiException(HttpStatus status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    public HttpStatus status() {
        return status;
    }

    public String code() {
        return code;
    }

    public static RtsApiException invalid(String message) {
        return new RtsApiException(HttpStatus.BAD_REQUEST, ErrorCodes.INVALID_REQUEST, message);
    }

    public static RtsApiException unauthorized() {
        return new RtsApiException(HttpStatus.UNAUTHORIZED, ErrorCodes.UNAUTHORIZED,
                Constants.MSG_UNAUTHORIZED);
    }

    public static RtsApiException forbidden(String message) {
        return new RtsApiException(HttpStatus.FORBIDDEN, ErrorCodes.FORBIDDEN, message);
    }

    public static RtsApiException notFound(String message) {
        return new RtsApiException(HttpStatus.NOT_FOUND, ErrorCodes.NOT_FOUND, message);
    }

    /** 500 with a message that is safe to show (log the detail where it happens). */
    public static RtsApiException serverError(String message) {
        return new RtsApiException(HttpStatus.INTERNAL_SERVER_ERROR, ErrorCodes.SERVER_ERROR, message);
    }

    public static RtsApiException tryAgain() {
        return new RtsApiException(HttpStatus.SERVICE_UNAVAILABLE, ErrorCodes.TRY_AGAIN,
                Constants.MSG_TRY_AGAIN);
    }
}
