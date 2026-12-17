package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.redis.RedisKeys;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import com.igot.cb.rtsapi.repository.RtsSessionStoreImpl.EndResult;
import com.igot.cb.websocket.store.RoomKeys;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** The launch in Redis: one key per run, SET NX to claim, JSON value, end through the Lua script. */
class RtsSessionStoreImplTest {

    static final Instant ON = Instant.parse("2026-12-15T05:00:00Z");
    static final RtsSessionRecord LAUNCH = new RtsSessionRecord("do_100", "do_300", "b1", "g1", "do_900", "do_901", "482913",
            "LIVE",
            "pc1", ON, null, null);
    static final String KEY = RedisKeys.launch(RoomKeys.of("do_100", "b1", "do_300", "g1"));

    @SuppressWarnings("unchecked")
    final ReactiveValueOperations<String, String> values = mock(ReactiveValueOperations.class);
    final ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
    final RtsSessionStoreImpl store = new RtsSessionStoreImpl(redis, new ObjectMapper());

    RtsSessionStoreImplTest() {
        when(redis.opsForValue()).thenReturn(values);
    }

    @Test
    void theKeyIsTheRunsRoomKey() {
        assertEquals("rts:{" + RoomKeys.of("do_100", "b1", "do_300", "g1") + "}:launch",
                RtsSessionStoreImpl.key("do_100", "do_300", "b1", "g1"));
    }

    @Test
    void claimIsSetIfAbsentWithTheTtl() {
        ArgumentCaptor<String> json = ArgumentCaptor.forClass(String.class);
        when(values.setIfAbsent(eq(KEY), json.capture(), eq(Duration.ofHours(3)))).thenReturn(Mono.just(true));
        assertTrue(store.claim(LAUNCH, Duration.ofHours(3)).block());
        assertEquals(LAUNCH, store.fromJson(json.getValue(), KEY).orElseThrow(), "what is written reads back");
        when(values.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(Mono.just(false));
        assertFalse(store.claim(LAUNCH, Duration.ofHours(3)).block(), "already launched");
    }

    @Test
    void aClaimThatRedisCannotAnswerIsTryAgain() {
        when(values.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenReturn(Mono.error(new IllegalStateException("down")));
        Mono<Boolean> claim = store.claim(LAUNCH, Duration.ofHours(1));
        RtsApiException e = org.junit.jupiter.api.Assertions.assertThrows(RtsApiException.class, claim::block);
        assertEquals("RTS_TRY_AGAIN", e.code());
    }

    @Test
    void findReadsTheJsonBack() throws Exception {
        when(values.get(KEY)).thenReturn(Mono.just(store.toJson(LAUNCH)));
        assertEquals(LAUNCH, store.find("do_100", "do_300", "b1", "g1").block());
    }

    @Test
    void anEndedLaunchReadsWithItsEndAndNoOneAsNull() {
        String json = "{\"programId\":\"do_100\",\"sessionId\":\"do_300\",\"batchId\":\"b1\","
                + "\"rtsQuestionGroupId\":\"g1\",\"rtsCode\":\"482913\",\"liveStatus\":\"ENDED\","
                + "\"launchedBy\":\"pc1\",\"launchedOn\":1765774800000,\"endedBy\":\"\","
                + "\"endedOn\":1765778400000,\"endReason\":\"COORDINATOR_LEFT\"}";
        when(values.get(KEY)).thenReturn(Mono.just(json));
        RtsSessionRecord l = store.find("do_100", "do_300", "b1", "g1").block();
        assertEquals("ENDED", l.liveStatus());
        assertEquals(Instant.ofEpochMilli(1765778400000L), l.endedOn());
        assertEquals("COORDINATOR_LEFT", l.endReason());
        assertNull(l.sourceProgramId());
    }

    @Test
    void noKeyAnUnreadableValueOrARedisErrorIsNoLaunch() {
        when(values.get(KEY)).thenReturn(Mono.empty());
        assertNull(store.find("do_100", "do_300", "b1", "g1").block());
        when(values.get(KEY)).thenReturn(Mono.just("{not json"));
        assertNull(store.find("do_100", "do_300", "b1", "g1").block());
        when(values.get(KEY)).thenReturn(Mono.error(new IllegalStateException("down")));
        assertNull(store.find("do_100", "do_300", "b1", "g1").block(), "the caller falls back to Cassandra");
    }

    @Test
    @SuppressWarnings("unchecked")
    void endRunsTheScriptAndMapsItsAnswer() {
        ArgumentCaptor<List<String>> args = ArgumentCaptor.forClass(List.class);
        when(redis.execute(eq(RtsSessionStoreImpl.END), eq(List.of(KEY)), args.capture())).thenReturn(Flux.just(1L));
        assertEquals(EndResult.ENDED,
                store.end("do_100", "do_300", "b1", "g1", null, ON, "COORDINATOR_LEFT").block());
        assertEquals(List.of("", String.valueOf(ON.toEpochMilli()), "COORDINATOR_LEFT"), args.getValue(),
                "no one = empty");
        assertEquals(EndResult.ALREADY_ENDED, RtsSessionStoreImpl.endResult(0L));
        assertEquals(EndResult.NOT_FOUND, RtsSessionStoreImpl.endResult(-1L));
        assertEquals(EndResult.NOT_FOUND, RtsSessionStoreImpl.endResult(null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void anEndThatRedisCannotAnswerIsTryAgain() {
        when(redis.execute(eq(RtsSessionStoreImpl.END), anyList(), anyList()))
                .thenReturn(Flux.error(new IllegalStateException("down")));
        Mono<RtsSessionStoreImpl.EndResult> end = store.end("do_100", "do_300", "b1", "g1", "pc1", ON, "ENDED_BY_COORDINATOR");
        RtsApiException e = org.junit.jupiter.api.Assertions.assertThrows(RtsApiException.class, end::block);
        assertEquals("RTS_TRY_AGAIN", e.code());
    }

    @Test
    void removeDeletesTheKeyAndSwallowsErrors() {
        when(redis.delete(KEY)).thenReturn(Mono.just(1L));
        store.remove("do_100", "do_300", "b1", "g1").block();
        verify(redis).delete(KEY);
        when(redis.delete(KEY)).thenReturn(Mono.error(new IllegalStateException("down")));
        store.remove("do_100", "do_300", "b1", "g1").block();
    }
}
