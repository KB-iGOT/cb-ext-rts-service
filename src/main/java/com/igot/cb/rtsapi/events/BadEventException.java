package com.igot.cb.rtsapi.events;

/**
 * An rts.response event that can never be written (not JSON, ids missing, question id not a timeuuid). The consumer
 * logs it and moves on.
 */
public class BadEventException extends RuntimeException {

    public BadEventException(String message) {
        super(message);
    }

    public BadEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
