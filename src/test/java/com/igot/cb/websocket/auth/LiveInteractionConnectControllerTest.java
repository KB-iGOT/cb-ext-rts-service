package com.igot.cb.websocket.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.IdentityVerifier;
import com.igot.cb.IdentityVerifier.Identity;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.support.RateLimiter;
import org.springframework.http.HttpStatus;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.websocket.store.RoomKeys;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

/** #14 validate: the body route (contract) and the older path route answer the same, with the same checks. */
class LiveInteractionConnectControllerTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final String BODY_LAUNCH = """
            {"request": {"programId": "do_100", "batchId": "b1", "sessionId": "do_300", "rtsQuestionGroupId": "g1",
                         "action": "LAUNCH"}}
            """;

    final List<RoomKeys.Ids> checkedIds = new ArrayList<>();
    final List<SessionAccess.Ask> asks = new ArrayList<>();
    final Map<String, AuthStore.Pass> passes = new HashMap<>();
    SessionAccess access = (who, ids, ask) -> {
        checkedIds.add(ids);
        asks.add(ask);
        return Mono.just(new SessionAccess.Access("COORDINATOR", "LIVE", 1_796_000_000_000L, "482913",
                1_795_000_000_000L, "Design Understanding"));
    };
    WebTestClient client;
    final RateLimiter limiter = mock(RateLimiter.class);

    @BeforeEach
    void setUp() {
        when(limiter.checkValidate(anyString())).thenReturn(Mono.empty());
        when(limiter.wrongCodeLocked(anyString(), anyString())).thenReturn(Mono.just(false));
        when(limiter.recordWrongCode(anyString(), anyString())).thenReturn(Mono.empty());
        RtsSettings settings = new RtsSettings(null, null, null, null,
                new RtsSettings.Auth(null, Duration.ofSeconds(60), "/rts/ws"),
                null);
        AuthStore store = new AuthStore() {
            public Mono<Void> putPass(String id, Pass p, Duration ttl) {
                passes.put(id, p);
                return Mono.empty();
            }

            public Mono<Pass> takePass(String id) {
                return Mono.justOrEmpty(passes.remove(id));
            }
        };
        IdentityVerifier identity = token -> "Bearer good".equals(token)
                ? Mono.just(new Identity("pc1", "PC"))
                : Mono.error(IdentityVerifier.unauthenticated("bad token"));
        client = WebTestClient.bindToController(new LiveInteractionConnectController(new LiveInteractionConnectService(
                new JoinPasses(store, settings), identity,
                (who, ids, ask) -> access.check(who, ids, ask), settings, limiter,
                "https://portal.example/app/live-interaction/join?programId={programId}&batchId={batchId}"
                        + "&sessionId={sessionId}&rtsQuestionGroupId={rtsQuestionGroupId}&code={code}", 300))).build();
    }

    JsonNode post(String uri, String body, int status) throws Exception {
        byte[] r = client.post().uri(uri).header("x-authenticated-user-token", "good").header("X-Request-ID", "req-123")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(body)
                .exchange().expectStatus().isEqualTo(status).expectBody().returnResult().getResponseBody();
        return MAPPER.readTree(r);
    }

    @Test
    void launchWithTheIdsInTheBody() throws Exception {
        JsonNode r = post("/rts/v1/live-interaction/connect", BODY_LAUNCH, 200);
        assertEquals(Constants.API_ID_CONNECT, r.at("/id").asText());
        assertEquals("req-123", r.at("/params/msgid").asText(), "the caller's X-Request-ID");
        assertEquals(36, r.at("/params/resmsgid").asText().length());
        assertEquals("SUCCESSFUL", r.at("/params/status").asText());
        assertEquals("COORDINATOR", r.at("/result/role").asText());
        assertEquals("LIVE", r.at("/result/liveStatus").asText());
        assertEquals("482913", r.at("/result/rtsCode").asText());
        assertEquals("Design Understanding", r.at("/result/title").asText());
        assertEquals("https://portal.example/app/live-interaction/join?programId=do_100&batchId=b1&sessionId=do_300"
                + "&rtsQuestionGroupId=g1&code=482913", r.at("/result/qrData").asText(), "the QR / deep link");
        String image = r.at("/result/qrImage").asText();
        assertTrue(image.startsWith("data:image/png;base64,"));
        assertEquals(r.at("/result/qrData").asText(), decodeQr(image), "the image is the QR of qrData");
        assertTrue(r.at("/result/updatedOn").asText().startsWith("2026-"));
        assertEquals(new RoomKeys.Ids("do_100", "b1", "do_300", "g1"), checkedIds.get(0));
        assertEquals("LAUNCH", asks.get(0).action());
        assertEquals("Bearer good", asks.get(0).token());
        AuthStore.Pass pass = passes.get(r.at("/result/pass").asText());
        assertEquals("do_300", pass.sessionId());
        assertEquals(RoomKeys.of("do_100", "b1", "do_300", "g1"), r.at("/result/roomKey").asText());
    }

    @Test
    void learnersGetNoCodeAndNoQrData() throws Exception {
        access = (who, ids, ask) -> Mono.just(new SessionAccess.Access("PARTICIPANT", "LIVE", 1L, null, null, "T"));
        JsonNode r = post("/rts/v1/live-interaction/connect",
                BODY_LAUNCH.replace("\"action\": \"LAUNCH\"", "\"action\": \"JOIN\", \"rtsCode\": \"482913\""), 200);
        assertTrue(r.at("/result/qrData").isMissingNode());
        assertTrue(r.at("/result/qrImage").isMissingNode());
        assertTrue(r.at("/result/rtsCode").isMissingNode());
    }

    @Test
    void theOldRouteAndTheOldFieldNameAreGone() throws Exception {
        client.post().uri("/rtsapi/v1/program/do_100/batch/b1/session/do_300/groups/g1/validate")
                .header("x-authenticated-user-token", "good").contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"request\": {\"action\": \"LAUNCH\"}}").exchange().expectStatus().isNotFound();
        client.post().uri("/rts/v1/batch/session/groups/validate")
                .header("x-authenticated-user-token", "good").contentType(MediaType.APPLICATION_JSON)
                .bodyValue(BODY_LAUNCH).exchange().expectStatus().isNotFound();
        post("/rts/v1/live-interaction/connect", BODY_LAUNCH.replace("rtsQuestionGroupId", "groupId"), 400);
        assertTrue(checkedIds.isEmpty());
    }

    @Test
    void theInteractionIdIsReadFromRtsQuestionGroupId() throws Exception {
        post("/rts/v1/live-interaction/connect", BODY_LAUNCH, 200);
        assertEquals(new RoomKeys.Ids("do_100", "b1", "do_300", "g1"), checkedIds.get(0));
    }

    @Test
    void missingOrMalformedIdsAndCodesAre400() throws Exception {
        post("/rts/v1/live-interaction/connect", "{\"request\": {\"action\": \"LAUNCH\"}}", 400);
        post("/rts/v1/live-interaction/connect", "{}", 400);
        post("/rts/v1/live-interaction/connect", BODY_LAUNCH.replace("\"g1\"", "\"g 1;drop\""), 400);
        post("/rts/v1/live-interaction/connect", BODY_LAUNCH.replace("LAUNCH", "END"), 400);
        JsonNode r = post("/rts/v1/live-interaction/connect",
                BODY_LAUNCH.replace("\"action\": \"LAUNCH\"", "\"action\": \"JOIN\", \"rtsCode\": \"12ab\""), 400);
        assertEquals("RTS_INVALID_REQUEST", r.at("/params/err").asText());
        assertTrue(checkedIds.isEmpty(), "nothing checked for a malformed request");
    }

    @Test
    void accessErrorsKeepTheirCodeAndStatus() throws Exception {
        access = (who, ids, ask) -> Mono.error(new RtsError("RTS_GROUP_DELETED", "deleted"));
        assertEquals("RTS_GROUP_DELETED",
                post("/rts/v1/live-interaction/connect", BODY_LAUNCH, 409).at("/params/err").asText());
        access = (who, ids, ask) -> Mono.error(new RtsError("RTS_NOT_ENROLLED", "no"));
        post("/rts/v1/live-interaction/connect", BODY_LAUNCH, 403);
        access = (who, ids, ask) -> Mono.error(new RtsError("RTS_INVALID_CODE", "no"));
        post("/rts/v1/live-interaction/connect", BODY_LAUNCH, 400);
        assertTrue(passes.isEmpty(), "no pass when access is refused");
    }

    static final String BODY_JOIN = BODY_LAUNCH.replace("\"action\": \"LAUNCH\"",
            "\"action\": \"JOIN\", \"rtsCode\": \"482913\"");

    @Test
    void overThePerUserLimitIs429AndNothingIsChecked() throws Exception {
        when(limiter.checkValidate("pc1")).thenReturn(Mono.error(new RtsApiException(HttpStatus.TOO_MANY_REQUESTS,
                ErrorCodes.TOO_MANY_REQUESTS, "slow down")));
        JsonNode r = post("/rts/v1/live-interaction/connect", BODY_LAUNCH, 429);
        assertEquals(ErrorCodes.TOO_MANY_REQUESTS, r.at("/params/err").asText());
        assertTrue(checkedIds.isEmpty(), "access not checked when over the limit");
        assertTrue(passes.isEmpty());
    }

    @Test
    void lockedOutAfterWrongCodesIs429() throws Exception {
        when(limiter.wrongCodeLocked(anyString(), anyString())).thenReturn(Mono.just(true));
        JsonNode r = post("/rts/v1/live-interaction/connect", BODY_JOIN, 429);
        assertEquals(ErrorCodes.TOO_MANY_REQUESTS, r.at("/params/err").asText());
        assertTrue(checkedIds.isEmpty(), "a locked user can't keep guessing");
    }

    @Test
    void launchIsNotSubjectToTheWrongCodeLockout() throws Exception {
        when(limiter.wrongCodeLocked(anyString(), anyString())).thenReturn(Mono.just(true));
        post("/rts/v1/live-interaction/connect", BODY_LAUNCH, 200);
    }

    @Test
    void aWrongCodeIsCounted() throws Exception {
        access = (who, ids, ask) -> Mono.error(new RtsError(ErrorCodes.INVALID_CODE, "no"));
        post("/rts/v1/live-interaction/connect", BODY_JOIN, 400);
        verify(limiter).recordWrongCode(org.mockito.ArgumentMatchers.eq("pc1"), anyString());
    }

    @Test
    void otherRefusalsAreNotCountedAsWrongCodes() throws Exception {
        access = (who, ids, ask) -> Mono.error(new RtsError("RTS_NOT_ENROLLED", "no"));
        post("/rts/v1/live-interaction/connect", BODY_JOIN, 403);
        verify(limiter, never()).recordWrongCode(anyString(), anyString());
    }

    @Test
    void aBadTokenIs401() throws Exception {
        byte[] r = client.post().uri("/rts/v1/live-interaction/connect").header("x-authenticated-user-token", "x")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(BODY_LAUNCH)
                .exchange().expectStatus().isEqualTo(401).expectBody().returnResult().getResponseBody();
        assertEquals("RTS_UNAUTHORIZED", MAPPER.readTree(r).at("/params/err").asText());
        assertNull(passes.values().stream().findAny().orElse(null));
    }

    /** Reads the QR back from the PNG (zxing decoder), to prove what a phone would scan. */
    static String decodeQr(String dataUri) throws Exception {
        byte[] png = java.util.Base64.getDecoder().decode(dataUri.substring("data:image/png;base64,".length()));
        java.awt.image.BufferedImage img = javax.imageio.ImageIO.read(new java.io.ByteArrayInputStream(png));
        int[] rgb = img.getRGB(0, 0, img.getWidth(), img.getHeight(), null, 0, img.getWidth());
        com.google.zxing.LuminanceSource src = new com.google.zxing.RGBLuminanceSource(img.getWidth(), img.getHeight(),
                rgb);
        return new com.google.zxing.qrcode.QRCodeReader()
                .decode(new com.google.zxing.BinaryBitmap(new com.google.zxing.common.HybridBinarizer(src))).getText();
    }

    @Test
    void aClosedRunIs200WithItsStatusAndMessageOnlyAndNoPass() throws Exception {
        access = (who, ids, ask) -> Mono.just(SessionAccess.Access.closed("RTS_RUN_ENDED",
                "This live interaction ended on 14 Dec 2026"));
        JsonNode r = post("/rts/v1/live-interaction/connect", BODY_JOIN, 200);
        assertEquals("SUCCESSFUL", r.at("/params/status").asText());
        assertEquals("OK", r.at("/responseCode").asText());
        assertEquals("RTS_RUN_ENDED", r.at("/result/liveStatus").asText());
        assertEquals("This live interaction ended on 14 Dec 2026", r.at("/result/message").asText());
        assertEquals(2, r.at("/result").size(), "liveStatus and message only");
        assertTrue(passes.isEmpty(), "no pass");
    }

    @Test
    void theAuthorizationHeaderIsUsedWithoutTheUserToken() {
        client.post().uri("/rts/v1/live-interaction/connect").header("Authorization", "Bearer good")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(BODY_LAUNCH)
                .exchange().expectStatus().isOk();
        assertEquals("Bearer good", asks.get(0).token());
    }

}
