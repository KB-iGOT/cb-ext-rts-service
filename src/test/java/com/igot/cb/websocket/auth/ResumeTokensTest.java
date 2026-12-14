package com.igot.cb.websocket.auth;

import com.igot.cb.redis.RedisKeys;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.auth.AuthStore.Pass;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import reactor.core.publisher.Mono;

/** Coordinator reconnect tokens: single use, capped from the first validate, cut to a grace when the socket drops. */
class ResumeTokensTest {

    static final Instant NOW = Instant.parse("2026-12-08T10:00:00Z");
    static final Pass PC = new Pass("pc1", "PC", AuthStore.COORDINATOR, AuthStore.DECK, "do_100", "b1", "do_300",
            "g1", "room1");
    final Map<String, String> store = new HashMap<>();
    ReactiveStringRedisTemplate redis;
    ReactiveValueOperations<String, String> ops;
    ResumeTokens tokens;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(ReactiveStringRedisTemplate.class);
        ops = mock(ReactiveValueOperations.class);
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.set(anyString(), anyString(), any(Duration.class))).thenAnswer(i -> {
            store.put(i.getArgument(0), i.getArgument(1));
            return Mono.just(true);
        });
        when(ops.getAndDelete(anyString())).thenAnswer(i -> Mono.justOrEmpty(store.remove(i.<String>getArgument(0))));
        when(redis.delete(anyString())).thenReturn(Mono.just(1L));
        when(redis.expire(anyString(), any(Duration.class))).thenReturn(Mono.just(true));
        tokens = at(NOW);
    }

    ResumeTokens at(Instant now) {
        return new ResumeTokens(redis, new ObjectMapper(), Duration.ofHours(4), Duration.ofMinutes(5).plusSeconds(30),
                Clock.fixed(now, ZoneOffset.UTC));
    }

    @Test
    void aTokenStandsForTheOriginalPassOnce() {
        ResumeTokens.Issued t = tokens.issue(PC, NOW.toEpochMilli()).block();
        assertNotNull(t);
        assertEquals(4 * 3600, t.expiresIn());
        verify(ops).set(eq(RedisKeys.resume(t.token())), anyString(), eq(Duration.ofHours(4)));
        ResumeTokens.Resume r = tokens.take(t.token()).block();
        assertEquals(PC, r.pass());
        assertEquals(NOW.toEpochMilli(), r.firstIssuedOn());
        assertNull(tokens.take(t.token()).block(), "single use");
    }

    @Test
    void theCapCountsFromTheFirstValidateNotFromTheReconnect() {
        long first = NOW.minus(Duration.ofHours(3)).toEpochMilli();
        ResumeTokens.Issued t = tokens.issue(PC, first).block();
        assertEquals(3600, t.expiresIn(), "one hour left of the four");
        verify(ops).set(anyString(), anyString(), eq(Duration.ofHours(1)));
        assertNull(tokens.issue(PC, NOW.minus(Duration.ofHours(4)).toEpochMilli()).block(), "past the cap: none");
        // stored before the cap, used after it: refused
        assertNull(at(NOW.plus(Duration.ofHours(1))).take(t.token()).block());
    }

    @Test
    void zeroMaxAgeTurnsResumeOff() {
        ResumeTokens off = new ResumeTokens(redis, new ObjectMapper(), Duration.ZERO, Duration.ofMinutes(1),
                Clock.fixed(NOW, ZoneOffset.UTC));
        assertNull(off.issue(PC, NOW.toEpochMilli()).block());
    }

    @Test
    void badInputIsNotLookedUp() {
        assertNull(tokens.take(null).block());
        assertNull(tokens.take(" ").block());
        assertNull(tokens.take("x".repeat(65)).block());
        verify(ops, never()).getAndDelete(anyString());
    }

    @Test
    void aCleanCloseDeletesALostOneKeepsItForTheGrace() {
        tokens.released("t1", true).block();
        verify(redis).delete(RedisKeys.resume("t1"));
        tokens.released("t2", false).block();
        verify(redis).expire(RedisKeys.resume("t2"), Duration.ofMinutes(5).plusSeconds(30));
        tokens.released(null, true).block();
    }
}
