package com.igot.cb.websocket.common;

/** A request that cannot be done; becomes "<EVENT>_RESULT" with status ERROR and this code. */
public class RtsError extends RuntimeException {

    public final String code;

    public RtsError(String code, String message) {
        super(message);
        this.code = code;
    }
}
