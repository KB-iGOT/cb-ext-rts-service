package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** The interaction status in Redis: one hash per interaction, changed by interaction-status.lua. */
class RedisInteractionStatusStoreTest {

    static final String KEY = "rts:interaction:g1";
    static final Instant SEEN = Instant.ofEpochMilli(1000);
    static final Instant NEXT = Instant.ofEpochMilli(2000);
    static final String TTL = String.valueOf(Constants.INTERACTION_STATUS_TTL.toMillis());

    final ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
    final RedisInteractionStatusStore store = new RedisInteractionStatusStore(redis);

    @SuppressWarnings("unchecked")
    private ArgumentCaptor<List<String>> answer(Flux<Long> result) {
        ArgumentCaptor<List<String>> args = ArgumentCaptor.forClass(List.class);
        when(redis.execute(eq(RedisInteractionStatusStore.CHANGE), eq(List.of(KEY)), args.capture()))
                .thenReturn(result);
        return args;
    }

    @Test
    void claimVersionSendsTheSeenAndNewVersion() {
        ArgumentCaptor<List<String>> args = answer(Flux.just(1L));
        assertTrue(store.claimVersion("g1", SEEN, NEXT).block(Duration.ofSeconds(5)));
        assertEquals(List.of("VERSION", "1000", "2000", TTL), args.getValue());
    }

    @Test
    void deleteChecksNoVersion() {
        ArgumentCaptor<List<String>> args = answer(Flux.just(0L));
        assertFalse(store.markDeleted("g1").block(Duration.ofSeconds(5)), "not ACTIVE");
        assertEquals(List.of("DELETE", "", "", TTL), args.getValue());
    }

    @Test
    void lockSendsTheSeenVersion() {
        ArgumentCaptor<List<String>> args = answer(Flux.just(1L));
        assertTrue(store.lock("g1", SEEN).block(Duration.ofSeconds(5)));
        assertEquals(List.of("LOCK", "1000", "", TTL), args.getValue());
    }

    @Test
    void noAnswerIsNotChanged() {
        answer(Flux.empty());
        assertFalse(store.lock("g1", null).block(Duration.ofSeconds(5)));
    }

    @Test
    void redisDownIsTryAgain() {
        answer(Flux.error(new IllegalStateException("down")));
        Mono<Boolean> change = store.claimVersion("g1", SEEN, NEXT);
        assertThrows(RtsApiException.class, () -> change.block(Duration.ofSeconds(5)));
    }

    @Test
    void forgetDeletesTheHashAndIgnoresErrors() {
        when(redis.delete(KEY)).thenReturn(Mono.just(1L));
        store.forget("g1").block(Duration.ofSeconds(5));
        verify(redis).delete(KEY);
        when(redis.delete(KEY)).thenReturn(Mono.error(new IllegalStateException("down")));
        store.forget("g1").block(Duration.ofSeconds(5));
    }

    @Test
    void theFakeFollowsTheSameRules() {
        FakeInteractionStatusStore fake = new FakeInteractionStatusStore();
        assertTrue(fake.claimVersion("g", SEEN, NEXT).block());
        assertFalse(fake.claimVersion("g", SEEN, NEXT).block(), "stale version");
        assertFalse(fake.lock("g", SEEN).block(), "edited since");
        assertTrue(fake.lock("g", NEXT).block());
        assertTrue(fake.lock("g", SEEN).block(), "already LOCKED");
        assertFalse(fake.markDeleted("g").block(), "locked is not deleted");
        fake.forget("g").block();
        assertTrue(fake.markDeleted("g").block());
        assertFalse(fake.claimVersion("g", null, NEXT).block(), "deleted");
    }
}
