package com.igot.cb.rtsapi.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.RtsApiException;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import reactor.core.publisher.Mono;

/**
 * Content reads through the common content cache Redis (key = content id, written by content-service): Redis first,
 * else content-service; RTS never writes the key. The session only when the program lists it.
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

    /** The common Redis as a map (what content-service stored). */
    final Map<String, String> stored = new ConcurrentHashMap<>();
    final ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
    @SuppressWarnings("unchecked")
    final ReactiveValueOperations<String, String> ops = mock(ReactiveValueOperations.class);

    @BeforeEach
    void redisAsMap() {
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.get(anyString())).thenAnswer(i -> Mono.justOrEmpty(stored.get(i.<String>getArgument(0))));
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
    CachedProgramClient client() {
        return new CachedProgramClient(content, MAPPER, redis);
    }

    @Test
    void notFoundIsAnError() {
        Mono<ProgramView> unknown = client().readProgram("do_999");
        assertThrows(RtsApiException.class, unknown::block);
    }

    @Test
    void contentInRedisIsUsedWithoutCallingContentService() {
        stored.put("do_100", PROGRAM);
        stored.put("do_300", SESSION);
        ProgramView p = client().readProgram("do_100", "do_300").block();
        assertTrue(p.isCreator("cc1"));
        assertEquals(2, p.findOfflineSession("do_300").orElseThrow().resourceCount());
        assertEquals(0, content.programReads.get(), "program from Redis");
        assertEquals(0, content.sessionReads.get(), "session from Redis");
    }

    @Test
    void absentKeyReadsContentServiceAndRtsNeverWrites() {
        CachedProgramClient c = client();
        c.readProgram("do_100", "do_300").block();
        c.readProgram("do_100", "do_300").block();
        assertEquals(2, content.programReads.get(), "content-service each time the key is absent");
        assertEquals(2, content.sessionReads.get());
        verify(ops, never()).set(anyString(), anyString(), any(Duration.class));
        verify(ops, never()).set(anyString(), anyString());
    }

    @Test
    void aRedisFailureReadsContentServiceAndStillAnswers() {
        when(ops.get(anyString())).thenReturn(Mono.error(new IllegalStateException("redis down")));
        ProgramView p = client().readProgram("do_100", "do_300").block();
        assertEquals("do_100", p.identifier());
        assertEquals(1, content.programReads.get());
    }

    @Test
    void anUnreadableOrNonObjectValueIsReadFromContentService() {
        stored.put("do_100", "not json");
        assertEquals("do_100", client().readProgram("do_100").block().identifier());
        stored.put("do_100", "\"just a string\"");
        assertEquals("do_100", client().readProgram("do_100").block().identifier());
        assertEquals(2, content.programReads.get());
    }

    @Test
    void theViewAnswersAccessChecksAndTheSessionAskedFor() {
        ProgramView p = client().readProgram("do_100", "do_300").block();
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
        ProgramView p = client().readProgram("do_100", "do_999").block();
        assertTrue(p.findOfflineSession("do_999").isEmpty());
        assertEquals(0, content.sessionReads.get(), "not in childNodes: not read");
    }

    @Test
    void aListedNodeThatIsNotAnOfflineSessionOrIsMissingIsNotASession() {
        CachedProgramClient c = client();
        assertTrue(c.readProgram("do_100", "do_200").block().findOfflineSession("do_200").isEmpty(), "Course Unit");
        ProgramView missing = c.readProgram("do_100", "do_301").block();
        assertTrue(missing.findOfflineSession("do_301").isEmpty(), "content-service has no such session");
        assertTrue(missing.isCreator("cc1"), "the program is still answered");
    }

}
