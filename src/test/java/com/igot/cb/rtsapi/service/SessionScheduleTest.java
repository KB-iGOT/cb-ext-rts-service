package com.igot.cb.rtsapi.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.FakeBatchRepository;
import com.igot.cb.rtsapi.common.Constants;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/** The session's day from batch_attributes.sessionDetails_v2[].startDate; anything unusable is no day. */
class SessionScheduleTest {

    final FakeBatchRepository batches = new FakeBatchRepository((p, b) -> Mono.empty());
    final SessionSchedule schedule = new SessionSchedule(batches, new ObjectMapper(),
            Clock.fixed(Instant.parse("2026-12-15T20:00:00Z"), Constants.BATCH_ZONE));

    Optional<LocalDate> day(String attributes) {
        if (attributes != null) {
            batches.attributes.put("do_1|b1", attributes);
        }
        return schedule.day("do_1", "b1", "do_300").block();
    }

    @Test
    void todayIsTheDayInIst() {
        assertEquals(LocalDate.parse("2026-12-16"), schedule.today(), "20:00 UTC is already the 16th in IST");
    }

    @Test
    void theStartDateOfTheSessionsEntry() {
        assertEquals(Optional.of(LocalDate.parse("2026-12-20")), day("""
                {"sessionDetails_v2":[{"sessionId":"do_299","startDate":"2026-12-01"},
                 {"sessionId":"do_300","startDate":" 2026-12-20 ","startTime":"10:00 AM"}]}"""));
    }

    @Test
    void noAttributesNoEntryOrNoListIsNoDay() {
        assertEquals(Optional.empty(), day(null), "no batch_attributes");
        assertEquals(Optional.empty(),
                day("{\"sessionDetails_v2\":[{\"sessionId\":\"do_299\",\"startDate\":\"2026-12-01\"}]}"),
                "session not listed");
        assertEquals(Optional.empty(), day("{\"sessionDetails_v2\":{}}"), "not a list");
        assertEquals(Optional.empty(), day("{}"), "no sessionDetails_v2");
    }

    @Test
    void aBlankOrUnreadableDateIsNoDay() {
        assertEquals(Optional.empty(), day("{\"sessionDetails_v2\":[{\"sessionId\":\"do_300\",\"startDate\":\"\"}]}"));
        assertEquals(Optional.empty(), day("{\"sessionDetails_v2\":[{\"sessionId\":\"do_300\"}]}"));
        assertEquals(Optional.empty(),
                day("{\"sessionDetails_v2\":[{\"sessionId\":\"do_300\",\"startDate\":\"15/12/2026\"}]}"));
    }

    @Test
    void unreadableOrTooLargeAttributesAreNoDay() {
        assertEquals(Optional.empty(), day("{not json"));
        assertEquals(Optional.empty(), day("{\"x\":\"" + "a".repeat(Constants.MAX_BATCH_ATTRIBUTES_CHARS) + "\"}"));
    }

    @Test
    void onlyTheFirstEntriesAreLookedAt() {
        StringBuilder json = new StringBuilder("{\"sessionDetails_v2\":[");
        for (int i = 0; i < Constants.MAX_METADATA_ENTRIES; i++) {
            json.append("{\"sessionId\":\"other").append(i).append("\"},");
        }
        json.append("{\"sessionId\":\"do_300\",\"startDate\":\"2026-12-20\"}]}");
        assertEquals(Optional.empty(), day(json.toString()));
    }

    @Test
    void aLaunchKeyLivesADayWhenTheSessionsDayIsKnownElseUntilAnHourAfterTheBatchsLastDay() {
        // now = 2026-12-16 01:30 IST
        assertEquals(java.time.Duration.ofDays(1),
                schedule.launchTtl(Optional.of(LocalDate.parse("2026-12-16")), LocalDate.parse("2026-12-31")),
                "session day known: 24h");
        assertEquals(java.time.Duration.parse("PT47H30M"),
                schedule.launchTtl(Optional.empty(), LocalDate.parse("2026-12-17")),
                "no session day: the batch's last day");
        assertEquals(java.time.Duration.ofDays(7), schedule.launchTtl(Optional.empty(), null), "neither: the maximum");
        assertEquals(Constants.LAUNCH_KEY_GRACE,
                schedule.launchTtl(Optional.empty(), LocalDate.parse("2026-12-10")),
                "batch ended: never less than the grace");
    }

}
