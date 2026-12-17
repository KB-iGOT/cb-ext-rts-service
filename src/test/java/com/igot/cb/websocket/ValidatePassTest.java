package com.igot.cb.websocket;

import com.igot.cb.IdentityVerifier;
import com.igot.cb.TestTokens;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import com.igot.cb.websocket.auth.AuthStore;
import com.igot.cb.websocket.auth.SessionAccess;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.websocket.store.SessionStore;
import com.igot.cb.websocket.store.SessionView;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import reactor.core.publisher.Mono;
import com.igot.cb.websocket.store.RoomKeys;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.WsClient.Client;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * #14 validate and one-time passes (Tech Design 4.4): the token says who the caller is; LAUNCH (coordinators only)
 * sets the session LIVE once; learners need LIVE; the pass carries user, role, view and the room, and the socket
 * accepts nothing else. Tokens are signed with a test realm key and checked by the real JWT verifier; a small
 * {@link TestAccess} stands in for the Cassandra checks (role from the token's roles, LAUNCH sets the room LIVE once,
 * learners need LIVE, an ended room refuses everyone): this test is about passes, not about batches and enrolment
 * (RtsSessionServiceTest covers those).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ValidatePassTest.TestAccess.class)
class ValidatePassTest {

    @DynamicPropertySource
    static void realmKey(DynamicPropertyRegistry r) {
        r.add("rts.auth.jwt.public-key", () -> TestTokens.PUBLIC_KEY);
    }

    /** The access rules this test needs, in memory; @Primary over the Cassandra checks. */
    @TestConfiguration
    static class TestAccess {

        @Bean
        @Primary
        SessionAccess testSessionAccess(SessionStore store) {
            Map<String, Long> launched = new ConcurrentHashMap<>();
            return (who, ids, ask) -> store.view(ids.roomKey()).flatMap(v -> {
                boolean coordinator = IdentityVerifier.rolesAt(who.claims(), "realm_access.roles")
                        .contains(TestTokens.COORDINATOR_ROLE);
                String role = coordinator ? AuthStore.COORDINATOR : AuthStore.PARTICIPANT;
                if (AuthStore.STAGE.equals(ask.view()) && !coordinator) {
                    return Mono.error(new RtsError("RTS_FORBIDDEN", "Stage View is for coordinators"));
                }
                if (v.status() == SessionView.Status.ENDED) {
                    return Mono.just(SessionAccess.Access.closed("RTS_RUN_ENDED",
                            "This live interaction ended on 15 Dec 2026"));
                }
                if (AuthStore.LAUNCH.equals(ask.action())) {
                    if (!coordinator) {
                        return Mono.error(new RtsError("RTS_FORBIDDEN", "Only the batch coordinator can launch"));
                    }
                    launched.putIfAbsent(ids.roomKey(), System.currentTimeMillis());
                } else if (!coordinator && !launched.containsKey(ids.roomKey())) {
                    return Mono.error(new RtsError("RTS_SESSION_NOT_LIVE", "This live interaction hasn't started"));
                }
                Long on = launched.get(ids.roomKey());
                return Mono.just(new SessionAccess.Access(role, on == null ? "NOT_STARTED" : "LIVE", on));
            });
        }
    }

    @BeforeAll
    static void needsRedis() {
        Assumptions.assumeTrue(RedisAvailable.up(), "Redis not running on localhost:6379");
    }

    @LocalServerPort
    int port;

    @Autowired
    ObjectMapper mapper;

    WebTestClient http;
    final String group = "grp_" + UUID.randomUUID().toString().substring(0, 6);

    @BeforeEach
    void client() {
        http = WebTestClient.bindToServer().baseUrl("http://localhost:" + port).build();
    }

    @Test
    void roomKeyIsTheDocumentedHash() {
        assertEquals("exki63C8tZ8jB0scey4PRZ", RoomKeys.of("do_P1", "B1", "S1", "grp_A"));
        assertEquals("0vPuIXb3zjJKs2xrAzploO", RoomKeys.of("do_P1", "B2", "S1", "grp_A"));
    }

    @Test
    void learnersWaitForLaunchAndOnlyCoordinatorsLaunch() {
        assertEquals("RTS_SESSION_NOT_LIVE", err(validate("asha", false, "JOIN", null), 409));
        assertEquals("RTS_FORBIDDEN", err(validate("asha", false, "LAUNCH", null), 403));
        assertEquals("RTS_FORBIDDEN", err(validate("asha", false, "JOIN", "STAGE"), 403));

        JsonNode pc = ok(validate("meena", true, "LAUNCH", null));
        assertEquals("COORDINATOR", pc.path("role").asText());
        assertEquals("DECK", pc.path("view").asText());
        assertEquals("LIVE", pc.path("liveStatus").asText());
        assertEquals("/rts/ws", pc.path("wsUrl").asText());
        assertEquals(60, pc.path("expiresIn").asInt());
        assertEquals(RoomKeys.of("do_P1", "B1", "S1", group), pc.path("roomKey").asText());
        // a second launch (co-trainer, double click) just joins
        assertEquals("LIVE", ok(validate("co", true, "LAUNCH", null)).path("liveStatus").asText());

        assertEquals("PARTICIPANT", ok(validate("asha", false, "JOIN", null)).path("role").asText());
        assertEquals("STAGE", ok(validate("meena", true, "JOIN", "STAGE")).path("view").asText());
        assertEquals("RTS_UNAUTHORIZED", err(http.post().uri(path()).bodyValue(request(
                Map.of("action", "JOIN"))).exchange(), 401));
        assertEquals("RTS_INVALID_REQUEST", err(validate("meena", true, "START", null), 400));
    }

    @Test
    void identityAndRoomComeOnlyFromThePassWhichIsSingleUse() throws Exception {
        String pcPass = ok(validate("meena", true, "LAUNCH", null)).path("pass").asText();
        Client pc = connect(pcPass);
        JsonNode st = pc.next("SESSION_STATE");
        assertEquals("COORDINATOR", st.at("/data/role").asText());
        assertEquals("WAITING", st.at("/data/status").asText(), "the lobby until Start");
        assertEquals(group, st.at("/data/rtsQuestionGroupId").asText());
        assertEquals(RoomKeys.of("do_P1", "B1", "S1", group), st.at("/data/roomKey").asText());

        // URL parameters claiming another identity or room are ignored
        String p = ok(validate("asha", false, "JOIN", null)).path("pass").asText();
        Client asha = new Client("ws://localhost:" + port + "/ws?pass=" + p + "&userId=meena&role=COORDINATOR"
                + "&rtsQuestionGroupId=other", mapper);
        assertEquals("PARTICIPANT", asha.next("SESSION_STATE").at("/data/role").asText());
        assertEquals("asha", pc.next("PARTICIPANT_JOINED").at("/data/userId").asText(), "seen in the lobby");

        // the same pass again, a made-up one, none, or an identity in the URL: ERROR UNAUTHORIZED, close 4401
        for (String query : List.of("pass=" + p, "pass=made-up", "",
                "programId=do_P1&batchId=B1&sessionId=S1&rtsQuestionGroupId=" + group + "&userId=x&role=COORDINATOR")) {
            Client c = new Client("ws://localhost:" + port + "/ws?" + query, mapper);
            assertEquals("UNAUTHORIZED", c.next("ERROR").at("/error/code").asText(), query);
            assertTrue(c.closed.await());
            assertEquals(4401, c.closeCode, query);
        }
    }

    @Test
    void anEndedRoomGivesNoPassButAnswers200WithItsStatusAndMessage() throws Exception {
        Client pc = connect(ok(validate("meena", true, "LAUNCH", null)).path("pass").asText());
        pc.next("SESSION_STATE");
        pc.send("END_SESSION", Map.of());
        pc.next("END_SESSION_RESULT");
        Thread.sleep(200);
        for (JsonNode r : List.of(ok(validate("asha", false, "JOIN", null)),
                ok(validate("meena", true, "LAUNCH", null)))) {
            assertEquals("RTS_RUN_ENDED", r.path("liveStatus").asText());
            assertEquals("This live interaction ended on 15 Dec 2026", r.path("message").asText());
            assertEquals(2, r.size(), "liveStatus and message only: " + r);
            assertTrue(r.path("pass").isMissingNode(), "no pass");
        }
    }

    // ---------------------------------------------------------------- helpers

    private String path() {
        return "/rts/v1/live-interaction/connect";
    }

    private Map<String, Object> request(Map<String, Object> fields) {
        Map<String, Object> req = new java.util.HashMap<>(Map.of("programId", "do_P1", "batchId", "B1",
                "sessionId", "S1", "rtsQuestionGroupId", group));
        req.putAll(fields);
        return Map.of("request", req);
    }

    /** The token says who the caller is (and, for TestAccess, whether a coordinator). */
    private WebTestClient.ResponseSpec validate(String userId, boolean coordinator, String action, String view) {
        Map<String, Object> req = view == null ? Map.of("action", action) : Map.of("action", action, "view", view);
        return http.post().uri(path())
                .header("x-authenticated-user-token", TestTokens.token(userId, userId, coordinator))
                .bodyValue(request(req)).exchange();
    }

    private JsonNode body(WebTestClient.ResponseSpec r, int status) {
        byte[] b = r.expectStatus().isEqualTo(status).expectBody().returnResult().getResponseBody();
        try {
            return mapper.readTree(b);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private JsonNode ok(WebTestClient.ResponseSpec r) {
        JsonNode b = body(r, 200);
        assertEquals("SUCCESSFUL", b.at("/params/status").asText());
        return b.path("result");
    }

    private String err(WebTestClient.ResponseSpec r, int status) {
        JsonNode b = body(r, status);
        assertEquals("FAILED", b.at("/params/status").asText());
        return b.at("/params/err").asText();
    }

    private Client connect(String pass) {
        return new Client("ws://localhost:" + port + "/ws?pass=" + pass, mapper);
    }
}
