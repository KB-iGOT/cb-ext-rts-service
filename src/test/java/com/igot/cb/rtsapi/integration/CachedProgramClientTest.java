package com.igot.cb.rtsapi.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.RtsApiException;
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

/**
 * Program reads for LAUNCH / JOIN / reports: the program and each session cached per pod for their own TTL, the
 * session only when the program lists it, errors and not-found not cached.
 */
class CachedProgramClientTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final String PROGRAM = """
            { "identifier": "do_100", "status": "Live", "channel": "ch1", "createdBy": "cc1",
              "batchSettings": [ { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] } ],
              "childNodes": ["do_200", "do_300", "do_301"] }
            """;
    static final String SESSION = """
            { "identifier": "do_300", "status": "Live", "primaryCategory": "Offline Session",
              "sessionResources": [ {"identifier": "r1"}, {"rtsQuestionGroupId": "do_g1"} ] }
            """;
    static final String UNIT = """
            { "identifier": "do_200", "status": "Live", "primaryCategory": "Course Unit" }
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

    /** Answers from the JSON above and counts the reads. */
    static final class FakeContent implements ContentReader {
        final AtomicInteger programReads = new AtomicInteger();
        final AtomicInteger sessionReads = new AtomicInteger();

        @Override
        public Mono<JsonNode> readProgramContent(String programId) {
            programReads.incrementAndGet();
            return "do_100".equals(programId) ? Mono.just(json(PROGRAM))
                    : Mono.error(RtsApiException.notFound("Program not found"));
        }

        @Override
        public Mono<JsonNode> readSessionContent(String sessionId) {
            sessionReads.incrementAndGet();
            return switch (sessionId) {
                case "do_300" -> Mono.just(json(SESSION));
                case "do_200" -> Mono.just(json(UNIT));
                default -> Mono.empty();
            };
        }

        static JsonNode json(String s) {
            try {
                return MAPPER.readTree(s);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    final FakeContent content = new FakeContent();
    final TestClock clock = new TestClock();

    CachedProgramClient client(Duration programTtl, Duration sessionTtl) {
        return new CachedProgramClient(content, MAPPER, programTtl, sessionTtl, clock);
    }

    @Test
    void programAndSessionAreEachReadOnceWithinTheirTtl() {
        CachedProgramClient c = client(Duration.ofMinutes(5), Duration.ofMinutes(1));
        c.readProgram("do_100", "do_300").block();
        c.readProgram("do_100", "do_300").block();
        assertEquals(1, content.programReads.get(), "program from the cache");
        assertEquals(1, content.sessionReads.get(), "session from the cache");

        clock.now.addAndGet(Duration.ofMinutes(1).toMillis() + 1);
        c.readProgram("do_100", "do_300").block();
        assertEquals(1, content.programReads.get(), "program still within its 5 min");
        assertEquals(2, content.sessionReads.get(), "session read again after its 1 min");

        clock.now.addAndGet(Duration.ofMinutes(4).toMillis());
        c.readProgram("do_100").block();
        assertEquals(2, content.programReads.get(), "program read again after its 5 min");
        assertEquals(2, content.sessionReads.get(), "no session asked: none read");
    }

    @Test
    void theViewAnswersAccessChecksAndTheSessionAskedFor() {
        ProgramView p = client(Duration.ofMinutes(5), Duration.ofMinutes(1)).readProgram("do_100", "do_300").block();
        assertEquals("do_100", p.identifier());
        assertEquals("ch1", p.channel());
        assertTrue(p.isCreator("cc1"));
        assertEquals(Set.of("MANAGE_OWN_BATCHES"), p.batchActivities("NATIONAL_LEAD_TRAINER"));
        assertEquals(2, p.findOfflineSession("do_300").orElseThrow().resourceCount());
        assertTrue(p.findSessionResource("do_300", "do_g1").isPresent(), "the session's links are read");
        assertTrue(p.findOfflineSession("do_301").isEmpty(), "only the session asked for is read");
    }

    @Test
    void aSessionTheProgramDoesNotListIsNotReadAndNotFound() {
        ProgramView p = client(Duration.ofMinutes(5), Duration.ofMinutes(1)).readProgram("do_100", "do_999").block();
        assertTrue(p.findOfflineSession("do_999").isEmpty());
        assertEquals(0, content.sessionReads.get(), "not in childNodes: not read");
    }

    @Test
    void aListedNodeThatIsNotAnOfflineSessionOrIsMissingIsNotASession() {
        CachedProgramClient c = client(Duration.ofMinutes(5), Duration.ofMinutes(1));
        assertTrue(c.readProgram("do_100", "do_200").block().findOfflineSession("do_200").isEmpty(), "Course Unit");
        ProgramView missing = c.readProgram("do_100", "do_301").block();
        assertTrue(missing.findOfflineSession("do_301").isEmpty(), "content-service has no such session");
        assertTrue(missing.isCreator("cc1"), "the program is still answered");
    }

    @Test
    void notFoundAndErrorsAreNotCached() {
        CachedProgramClient c = client(Duration.ofMinutes(5), Duration.ofMinutes(1));
        Mono<ProgramView> unknown = c.readProgram("do_999");
        assertThrows(RtsApiException.class, unknown::block);
        assertThrows(RtsApiException.class, unknown::block);
        assertEquals(2, content.programReads.get());
        c.readProgram("do_100", "do_301").block();
        c.readProgram("do_100", "do_301").block();
        assertEquals(2, content.sessionReads.get(), "an empty session read is not cached");
    }

    @Test
    void zeroTtlTurnsTheCacheOff() {
        CachedProgramClient c = client(Duration.ZERO, Duration.ZERO);
        c.readProgram("do_100", "do_300").block();
        c.readProgram("do_100", "do_300").block();
        assertEquals(2, content.programReads.get());
        assertEquals(2, content.sessionReads.get());
    }

    @Test
    void aFullCacheDropsExpiredEntriesThenClears() {
        CachedProgramClient c = client(Duration.ofMinutes(5), Duration.ofMinutes(1));
        ContentReader many = new ContentReader() {
            @Override
            public Mono<JsonNode> readProgramContent(String programId) {
                return Mono.just(FakeContent.json("{\"identifier\":\"" + programId + "\"}"));
            }

            @Override
            public Mono<JsonNode> readSessionContent(String sessionId) {
                return Mono.empty();
            }
        };
        CachedProgramClient full = new CachedProgramClient(many, MAPPER, Duration.ofMinutes(5), Duration.ofMinutes(1),
                clock);
        for (int i = 0; i <= CachedProgramClient.MAX_ENTRIES; i++) {
            full.readProgram("do_" + i).block();
        }
        clock.now.addAndGet(Duration.ofMinutes(6).toMillis());
        full.readProgram("do_new").block();
        assertEquals("do_new", full.readProgram("do_new").block().identifier());
        assertEquals("do_100", c.readProgram("do_100").block().identifier());
    }
}
