package com.igot.cb.rtsapi.support;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * The createdOn / updatedOn format of the REST responses (rtsapi.timestamp-format, in UTC). The same format is
 * used to read an updatedOn the client sends back, so a changed format still round-trips.
 */
public final class Timestamps {

    private final DateTimeFormatter formatter;

    public Timestamps(String pattern) {
        this.formatter = DateTimeFormatter.ofPattern(pattern).withZone(ZoneOffset.UTC);
    }

    /** null stays null. */
    public String format(Instant instant) {
        return instant == null ? null : formatter.format(instant);
    }

    /** Throws DateTimeParseException when the text is not in the configured format. */
    public Instant parse(String text) {
        return formatter.parse(text, Instant::from);
    }
}
