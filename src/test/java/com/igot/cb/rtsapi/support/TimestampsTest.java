package com.igot.cb.rtsapi.support;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.common.Constants;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import org.junit.jupiter.api.Test;

/** rtsapi.timestamp-format: the default keeps millis and Z (UTC), a custom one is used as given, a bad one fails start-up. */
class TimestampsTest {

    @Test
    void defaultFormatIsUtcWithMillis() {
        Timestamps t = new Timestamps(Constants.DEFAULT_TIMESTAMP_FORMAT);
        assertEquals("2026-12-02T10:00:00.000Z", t.format(Instant.parse("2026-12-02T10:00:00Z")));
        assertEquals("2026-12-02T10:00:00.123Z", t.format(Instant.parse("2026-12-02T10:00:00.123Z")));
        assertNull(t.format(null));
    }

    @Test
    void parseIsTheReverseOfFormat() {
        Timestamps t = new Timestamps(Constants.DEFAULT_TIMESTAMP_FORMAT);
        Instant i = Instant.parse("2026-12-03T08:34:45.266Z");
        assertEquals(i, t.parse(t.format(i)));
        assertThrows(DateTimeParseException.class, () -> t.parse("03-12-2026"));
    }

    @Test
    void settingsDefaultTheFormatAndRejectABadOne() {
        assertEquals(Constants.DEFAULT_TIMESTAMP_FORMAT, TestSettings.settings().timestampFormat());
        assertEquals(Constants.DEFAULT_TIMESTAMP_FORMAT, TestSettings.withTimestampFormat(" ").timestampFormat());
        assertThrows(IllegalArgumentException.class, () -> TestSettings.withTimestampFormat("yyyy-MM-dd'T"));
    }
}
