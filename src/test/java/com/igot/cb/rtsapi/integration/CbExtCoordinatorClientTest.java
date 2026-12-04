package com.igot.cb.rtsapi.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import reactor.core.publisher.Mono;

/** cb-ext GET /v1/program/{id}/coordinators, the role-name to code mapping and the Redis cache. */
class CbExtCoordinatorClientTest {

    static final String COORDINATORS = """
            { "id": "api.program.coordinator.read", "result": { "coordinators": [
                { "userId": "pc1", "roleId": 1, "trainerType": "Program Coordinator", "isCoTrainer": false },
                { "userId": "nlt1", "roleId": 10, "trainerType": "National Lead Trainer", "isCoTrainer": false },
                { "userId": "smt1", "roleId": 30, "trainerType": "State Master Trainer", "isCoTrainer": true },
                { "userId": "", "trainerType": "State Lead Trainer" },
                { "userId": "x1" } ] } }
            """;

    static final ObjectMapper MAPPER = new ObjectMapper();
    HttpServer server;
    final AtomicInteger calls = new AtomicInteger();
    final List<String> paths = new ArrayList<>();
    final List<String> tokens = new ArrayList<>();
    ReactiveStringRedisTemplate redis;
    ReactiveValueOperations<String, String> ops;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void redis() {
        redis = mock(ReactiveStringRedisTemplate.class);
        ops = mock(ReactiveValueOperations.class);
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.get(anyString())).thenReturn(Mono.empty());
        when(ops.set(anyString(), anyString(), any(Duration.class))).thenReturn(Mono.just(true));
    }

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    CbExtCoordinatorClient client(int status, String body) throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            calls.incrementAndGet();
            paths.add(ex.getRequestMethod() + " " + ex.getRequestURI().getPath());
            tokens.add(ex.getRequestHeaders().getFirst("x-authenticated-user-token"));
            byte[] out = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(status, out.length);
            ex.getResponseBody().write(out);
            ex.close();
        });
        server.start();
        RtsApiSettings s = TestSettings.settings();
        RtsApiSettings withCbExt = new RtsApiSettings(s.roleClaim(), s.contentCreatorRoles(), s.allowDemoIdentity(),
                s.cassandra(), s.contentService(), s.elasticsearch(), s.limits(), s.rateLimit(), s.images(),
                s.timestampFormat(), s.search(), new RtsApiSettings.Coordination(null,
                        "http://127.0.0.1:" + server.getAddress().getPort(), null, Duration.ofSeconds(2), null, 0));
        return new CbExtCoordinatorClient(withCbExt, redis, MAPPER);
    }

    @Test
    void readsTheProgramsCoordinatorsAsRoleCodesAndCachesThem() throws Exception {
        Map<String, String> m = client(200, COORDINATORS).coordinators("do_100", "tok-1").block(Duration.ofSeconds(5));
        assertEquals(Map.of("pc1", "PROGRAM_COORDINATOR", "nlt1", "NATIONAL_LEAD_TRAINER",
                "smt1", "STATE_MASTER_TRAINER"), m, "entries without a user id or role are skipped");
        assertEquals(List.of("GET /v1/program/do_100/coordinators"), paths);
        assertEquals(List.of("tok-1"), tokens, "called as the user");
        verify(ops).set(eq("rts:pc:do_100"), anyString(), eq(Duration.ofMinutes(5)));
    }

    @Test
    void aCachedProgramNeedsNoCall() throws Exception {
        when(ops.get("rts:pc:do_100")).thenReturn(Mono.just("{\"pc1\":\"PROGRAM_COORDINATOR\"}"));
        Map<String, String> m = client(200, COORDINATORS).coordinators("do_100", "tok").block(Duration.ofSeconds(5));
        assertEquals(Map.of("pc1", "PROGRAM_COORDINATOR"), m);
        assertEquals(0, calls.get());
    }

    @Test
    void anEmptyCachedListIsUsedToo() throws Exception {
        when(ops.get("rts:pc:do_100")).thenReturn(Mono.just("{}"));
        assertTrue(client(200, COORDINATORS).coordinators("do_100", "tok").block(Duration.ofSeconds(5)).isEmpty());
        assertEquals(0, calls.get());
    }

    @Test
    void cbExtsBadRequestMeansNoCoordinators() throws Exception {
        String empty = "{\"params\": {\"status\": \"FAILED\"}, \"result\": {\"coordinators\": []}}";
        assertTrue(client(400, empty).coordinators("do_100", "tok").block(Duration.ofSeconds(5)).isEmpty());
        verify(ops).set(eq("rts:pc:do_100"), eq("{}"), any(Duration.class));
    }

    @Test
    void cbExtDownIsTryAgainAndNothingIsCached() throws Exception {
        CbExtCoordinatorClient c = client(500, "{\"error\": \"boom\"}");
        RtsApiException e = assertThrows(RtsApiException.class,
                () -> c.coordinators("do_100", "tok").block(Duration.ofSeconds(5)));
        assertEquals("RTS_TRY_AGAIN", e.code());
        verify(ops, never()).set(anyString(), anyString(), any(Duration.class));
    }

    @Test
    void redisProblemsOnlySkipTheCache() throws Exception {
        when(ops.get(anyString())).thenReturn(Mono.error(new IllegalStateException("redis down")));
        when(ops.set(anyString(), anyString(), any(Duration.class))).thenReturn(Mono.error(new IllegalStateException("down")));
        Map<String, String> m = client(200, COORDINATORS).coordinators("do_100", "tok").block(Duration.ofSeconds(5));
        assertEquals("NATIONAL_LEAD_TRAINER", m.get("nlt1"));
        when(ops.get(anyString())).thenReturn(Mono.just("not json"));
        assertEquals(3, client(200, COORDINATORS).coordinators("do_100", "tok").block(Duration.ofSeconds(5)).size(),
                "an unreadable entry is read again from cb-ext");
    }

    @Test
    void roleNamesBecomeCodes() {
        assertEquals("NATIONAL_LEAD_TRAINER", CbExtCoordinatorClient.roleCode("National Lead Trainer"));
        assertEquals("PROGRAM_COORDINATOR", CbExtCoordinatorClient.roleCode(" program  coordinator "));
        assertEquals("STATE_LEAD_TRAINER", CbExtCoordinatorClient.roleCode("STATE_LEAD_TRAINER"));
        assertNull(CbExtCoordinatorClient.roleCode("  "));
        assertNull(CbExtCoordinatorClient.roleCode("--"));
    }
}
