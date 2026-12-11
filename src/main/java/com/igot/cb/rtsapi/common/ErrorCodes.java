package com.igot.cb.rtsapi.common;

/** params.err values of the RTS REST APIs (technical design, section 7.1). */
public final class ErrorCodes {

    public static final String INVALID_REQUEST = "RTS_INVALID_REQUEST";
    public static final String UNAUTHORIZED = "RTS_UNAUTHORIZED";
    public static final String FORBIDDEN = "RTS_FORBIDDEN";
    public static final String NOT_FOUND = "RTS_NOT_FOUND";
    public static final String RESOURCE_LIMIT_REACHED = "RTS_RESOURCE_LIMIT_REACHED";
    public static final String GROUP_DELETED = "RTS_GROUP_DELETED";
    public static final String CONFLICT = "RTS_CONFLICT";
    public static final String GROUP_LOCKED = "RTS_GROUP_LOCKED";
    public static final String BATCH_CLOSED = "RTS_BATCH_CLOSED";
    public static final String BATCH_NOT_STARTED = "RTS_BATCH_NOT_STARTED";
    public static final String NOT_ENROLLED = "RTS_NOT_ENROLLED";
    public static final String SESSION_NOT_LIVE = "RTS_SESSION_NOT_LIVE";
    public static final String RUN_ENDED = "RTS_RUN_ENDED";
    /** A report asked for before the interaction's run in the batch session has ended (or before it was launched). */
    public static final String SESSION_NOT_ENDED = "RTS_SESSION_NOT_ENDED";
    public static final String INVALID_CODE = "RTS_INVALID_CODE";
    public static final String PAYLOAD_TOO_LARGE = "RTS_PAYLOAD_TOO_LARGE";
    public static final String UNSUPPORTED_MEDIA_TYPE = "RTS_UNSUPPORTED_MEDIA_TYPE";
    public static final String TOO_MANY_REQUESTS = "RTS_TOO_MANY_REQUESTS";
    public static final String TRY_AGAIN = "RTS_TRY_AGAIN";
    public static final String SERVER_ERROR = "RTS_SERVER_ERROR";

    private ErrorCodes() {
    }
}
