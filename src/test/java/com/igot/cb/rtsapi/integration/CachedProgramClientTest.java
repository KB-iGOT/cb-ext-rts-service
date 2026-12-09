package com.igot.cb.rtsapi.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/** Program reads for access checks (LAUNCH / JOIN): cached per pod for the TTL, compacted, errors not cached. */
class CachedProgramClientTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final String PROGRAM = """
            { "identifier": "do_100", "status": "Live", "channel": "ch1", "createdBy": "cc1",
              "batchSettings": [ { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] } ],
              "children": [
                { "identifier": "do_200", "primaryCategory": "Course Unit", "description": "big text",
                  "children": [ { "identifier": "do_300", "primaryCategory": "Offline Session",
                                  "sessionResources": [ {"identifier": "r1"}, {"identifier": "r2"} ] },
                                { "identifier": "do_400", "primaryCategory": "Learning Resource" } ] },
                { "identifier": "do_301", "primaryCategory": "Offline Session" } ] }
            """;

    /** A clock the test moves. */
    static final class TestClock extends Clock {
        final AtomicLong now = new AtomicLong(Instant.parse("2026-12-08T10:00:00Z").toEpochMilli());

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(now.get());
        }
    }

    final AtomicInteger reads = new AtomicInteger();
    final TestClock clock = new TestClock();

    ProgramView full() throws Exception {
        return ProgramView.of(MAPPER.readTree(PROGRAM), MAPPER);
    }

    ProgramClient source() {
        return id -> {
            reads.incrementAndGet();
            try {
                return "do_100".equals(id) ? Mono.just(full()) : Mono.empty();
            } catch (Exception e) {
                return Mono.error(e);
            }
        };
    }

    @Test
    void readOnceWithinTheTtlThenAgain() {
        CachedProgramClient c = new CachedProgramClient(source(), Duration.ofMinutes(5), clock);
        c.readDraftHierarchy("do_100").block();
        c.readDraftHierarchy("do_100").block();
        assertEquals(1, reads.get(), "second call served from the cache");
        clock.now.addAndGet(Duration.ofMinutes(5).toMillis() + 1);
        c.readDraftHierarchy("do_100").block();
        assertEquals(2, reads.get(), "read again after the TTL");
    }

    @Test
    void notFoundAndErrorsAreNotCached() {
        CachedProgramClient c = new CachedProgramClient(source(), Duration.ofMinutes(5), clock);
        c.readDraftHierarchy("do_999").block();
        c.readDraftHierarchy("do_999").block();
        assertEquals(2, reads.get());
        AtomicInteger calls = new AtomicInteger();
        CachedProgramClient failing = new CachedProgramClient(id -> {
            calls.incrementAndGet();
            return Mono.error(new IllegalStateException("content service down"));
        }, Duration.ofMinutes(5), clock);
        assertThrows(IllegalStateException.class, () -> failing.readDraftHierarchy("do_100").block());
        assertThrows(IllegalStateException.class, () -> failing.readDraftHierarchy("do_100").block());
        assertEquals(2, calls.get());
    }

    @Test
    void zeroTtlTurnsTheCacheOff() {
        CachedProgramClient c = new CachedProgramClient(source(), Duration.ZERO, clock);
        c.readDraftHierarchy("do_100").block();
        c.readDraftHierarchy("do_100").block();
        assertEquals(2, reads.get());
    }

    @Test
    void theCachedCopyAnswersAccessChecksLikeTheFullHierarchy() throws Exception {
        ProgramView full = full();
        ProgramView cached = new CachedProgramClient(source(), Duration.ofMinutes(5), clock)
                .readDraftHierarchy("do_100").block();
        assertEquals(full.identifier(), cached.identifier());
        assertEquals(full.channel(), cached.channel());
        assertEquals(full.isRetired(), cached.isRetired());
        assertTrue(cached.isCreator("cc1"));
        assertEquals(Set.of("MANAGE_OWN_BATCHES"), cached.batchActivities("NATIONAL_LEAD_TRAINER"));
        assertEquals(full.findOfflineSession("do_300"), cached.findOfflineSession("do_300"));
        assertEquals(2, cached.findOfflineSession("do_300").orElseThrow().resourceCount());
        assertEquals(full.findOfflineSession("do_301"), cached.findOfflineSession("do_301"));
        assertFalse(cached.findOfflineSession("do_400").isPresent(), "not an offline session");
        assertFalse(cached.findOfflineSession("do_200").isPresent());
        assertFalse(cached.findOfflineSession("do_999").isPresent());
    }
}
