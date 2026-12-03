package com.igot.cb.rtsapi.support;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import reactor.core.publisher.Mono;

class RateLimiterTest {

    ReactiveStringRedisTemplate redis;
    ReactiveValueOperations<String, String> ops;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redis = mock(ReactiveStringRedisTemplate.class);
        ops = mock(ReactiveValueOperations.class);
        when(redis.opsForValue()).thenReturn(ops);
        when(redis.expire(anyString(), any(Duration.class))).thenReturn(Mono.just(true));
    }

    static RtsApiSettings settings(RtsApiSettings.RateLimit rl) {
        return new RtsApiSettings("user_roles", List.of("CONTENT_CREATOR"), false, null, null, null,
                new RtsApiSettings.Limits(200, 1000, 10, 1000, 2, 8, 500, Map.of(), 3, 65536, 10), rl,
                new RtsApiSettings.Images(List.of(), 2048), null, null);
    }

    @Test
    void keyTtlFromConfigIsSetOnEveryCall() {
        when(ops.increment(anyString())).thenReturn(Mono.just(1L), Mono.just(2L));
        RateLimiter limiter = new RateLimiter(redis, settings(
                new RtsApiSettings.RateLimit(60, Duration.ofMinutes(1), Duration.ofMinutes(3), Duration.ofSeconds(1))));
        limiter.checkWrite("u1").block(Duration.ofSeconds(5));
        limiter.checkWrite("u1").block(Duration.ofSeconds(5));
        verify(redis, times(2)).expire(startsWith("rts:rl:write:u1:"), eq(Duration.ofMinutes(3)));
    }

    @Test
    void overTheLimitIs429() {
        when(ops.increment(anyString())).thenReturn(Mono.just(61L));
        RateLimiter limiter = new RateLimiter(redis, settings(new RtsApiSettings.RateLimit(60)));
        RtsApiException e = assertThrows(RtsApiException.class, () -> limiter.checkWrite("u1").block());
        assertEquals(ErrorCodes.TOO_MANY_REQUESTS, e.code());
    }

    @Test
    void redisDownLetsTheCallThrough() {
        when(ops.increment(anyString())).thenReturn(Mono.error(new IllegalStateException("redis down")));
        RateLimiter limiter = new RateLimiter(redis, settings(new RtsApiSettings.RateLimit(60)));
        limiter.checkWrite("u1").block(Duration.ofSeconds(5));
    }

    @Test
    void zeroTurnsTheLimitOff() {
        RateLimiter limiter = new RateLimiter(redis, settings(new RtsApiSettings.RateLimit(0)));
        limiter.checkWrite("u1").block(Duration.ofSeconds(5));
        verify(redis, times(0)).opsForValue();
    }

    @Test
    void defaultsAndInvalidTtl() {
        RtsApiSettings.RateLimit d = new RtsApiSettings.RateLimit(60);
        assertEquals(Duration.ofMinutes(1), d.window());
        assertEquals(Duration.ofMinutes(2), d.keyTtl());
        assertEquals(Duration.ofSeconds(1), d.redisTimeout());
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> new RtsApiSettings.RateLimit(60, Duration.ofMinutes(2), Duration.ofMinutes(1), null));
        assertTrue(e.getMessage().contains("key-ttl"));
        assertThrows(IllegalArgumentException.class,
                () -> new RtsApiSettings.RateLimit(60, Duration.ofMinutes(1), Duration.ofMinutes(1), null));
    }
}
