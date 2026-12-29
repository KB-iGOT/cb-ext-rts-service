package com.igot.cb.websocket.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.igot.cb.IdentityVerifier;
import com.igot.cb.IdentityVerifier.Identity;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.support.RateLimiter;
import com.igot.cb.websocket.auth.LiveInteractionConnectController.LiveInteractionConnectRequest;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.websocket.store.RoomKeys;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import reactor.core.publisher.Mono;

/** The connect API's logic on its own: request checks, token, rate limits, access, pass and QR join link. */
class LiveInteractionConnectServiceTest {

    static final String JOIN_LINK = "https://portal.example/join?programId={programId}&batchId={batchId}"
            + "&sessionId={sessionId}&rtsQuestionGroupId={rtsQuestionGroupId}&code={code}";
    static final SessionAccess.Access COORDINATOR_LIVE = new SessionAccess.Access("COORDINATOR", "LIVE",
            1_796_000_000_000L, "482913", 1_795_000_000_000L, "Design Understanding");

    final Map<String, AuthStore.Pass> storedPasses = new HashMap<>();
    final List<SessionAccess.Ask> asks = new ArrayList<>();
    final List<String> verifiedTokens = new ArrayList<>();
    final RateLimiter rateLimiter = mock(RateLimiter.class);
    SessionAccess.Access accessAnswer = COORDINATOR_LIVE;
    RuntimeException accessError;
    JoinPasses joinPasses;
    RtsSettings settings;

    @BeforeEach
    void setUp() {
        when(rateLimiter.checkValidate(anyString())).thenReturn(Mono.empty());
        when(rateLimiter.wrongCodeLocked(anyString(), anyString())).thenReturn(Mono.just(false));
        when(rateLimiter.recordWrongCode(anyString(), anyString())).thenReturn(Mono.empty());
        settings = new RtsSettings(null, null, null, null, new RtsSettings.Auth(null, Duration.ofSeconds(60), "/rts/ws"),
                null);
        joinPasses = new JoinPasses(new AuthStore() {
            public Mono<Void> putPass(String id, AuthStore.Pass pass, Duration ttl) {
                storedPasses.put(id, pass);
                return Mono.empty();
            }

            public Mono<AuthStore.Pass> takePass(String id) {
                return Mono.justOrEmpty(storedPasses.remove(id));
            }
        }, settings);
    }

    LiveInteractionConnectService service(String joinLinkTemplate, int qrImageSize) {
        IdentityVerifier identityVerifier = token -> {
            verifiedTokens.add(token);
            return "Bearer good".equals(token) ? Mono.just(new Identity("pc1", "PC"))
                    : Mono.error(IdentityVerifier.unauthenticated("bad token"));
        };
        SessionAccess sessionAccess = (user, roomIds, ask) -> {
            asks.add(ask);
            return accessError != null ? Mono.error(accessError) : Mono.just(accessAnswer);
        };
        return new LiveInteractionConnectService(joinPasses, identityVerifier, sessionAccess, settings, rateLimiter,
                joinLinkTemplate, qrImageSize);
    }

    static LiveInteractionConnectRequest.Body request(String action, String view, String rtsCode) {
        return new LiveInteractionConnectRequest.Body("do_100", "b1", "do_300", "g1", action, view, rtsCode);
    }

    static RtsError errorOf(Mono<?> call) {
        return assertThrows(RtsError.class, call::block);
    }

    @Test
    void launchIssuesAPassWithTheRoomDetailsJoinLinkAndQrImage() {
        Map<String, Object> result = service(JOIN_LINK, 120).connect(request("launch", "stage", null), "good", null)
                .block();

        assertNotNull(result);
        String passId = (String) result.get(Constants.KEY_PASS);
        assertEquals("pc1", storedPasses.get(passId).userId());
        assertEquals("STAGE", result.get(Constants.KEY_VIEW), "a coordinator keeps the view asked for");
        assertEquals("COORDINATOR", result.get(Constants.KEY_ROLE));
        assertEquals(60L, result.get(Constants.KEY_EXPIRES_IN));
        assertEquals("/rts/ws", result.get(Constants.KEY_WS_URL));
        assertEquals("PC", result.get(Constants.KEY_USER_NAME));
        assertEquals("482913", result.get(Constants.KEY_RTS_CODE));
        assertEquals("2026-11-30T00:53:20Z", result.get(Constants.KEY_LAUNCHED_ON));
        assertEquals("https://portal.example/join?programId=do_100&batchId=b1&sessionId=do_300"
                + "&rtsQuestionGroupId=g1&code=482913", result.get(Constants.KEY_QR_DATA));
        assertTrue(((String) result.get(Constants.KEY_QR_IMAGE)).startsWith("data:image/png;base64,"));
        assertEquals("LAUNCH", asks.get(0).action(), "action is upper-cased");
        assertEquals("Bearer good", verifiedTokens.get(0));
    }

    @Test
    void aLearnerAlwaysGetsTheDeckViewAndNoTimesWhenNotKnown() {
        accessAnswer = new SessionAccess.Access("LEARNER", "LIVE", null);

        Map<String, Object> result = service(JOIN_LINK, 120).connect(request(null, "STAGE", null), "good", null)
                .block();

        assertEquals("DECK", result.get(Constants.KEY_VIEW));
        assertEquals("JOIN", asks.get(0).action(), "JOIN when no action is sent");
        assertNull(result.get(Constants.KEY_LAUNCHED_ON));
        assertNull(result.get(Constants.KEY_UPDATED_ON));
        assertNull(result.get(Constants.KEY_QR_DATA), "no join link without an rtsCode");
        assertNull(result.get(Constants.KEY_QR_IMAGE));
    }

    @Test
    void noJoinLinkOrQrImageWithoutATemplateOrWithQrSizeZero() {
        Map<String, Object> noTemplate = service("", 120).connect(request("JOIN", null, null), "good", null).block();
        assertNull(noTemplate.get(Constants.KEY_QR_DATA));

        Map<String, Object> nullTemplate = service(null, 120).connect(request("JOIN", null, null), "good", null)
                .block();
        assertNull(nullTemplate.get(Constants.KEY_QR_DATA));

        Map<String, Object> qrOff = service(JOIN_LINK, 0).connect(request("JOIN", null, null), "good", null).block();
        assertNotNull(qrOff.get(Constants.KEY_QR_DATA));
        assertNull(qrOff.get(Constants.KEY_QR_IMAGE), "qr-size 0 = no image");
    }

    @Test
    void aQrImageThatCannotBeMadeIsLeftOutNotAnError() {
        LiveInteractionConnectService service = service(JOIN_LINK, 120);
        assertEquals("", service.buildQrImage("x".repeat(10_000)).block(), "too long for a QR code");
    }

    @Test
    void theAuthorizationHeaderIsUsedWhenThereIsNoUserToken() {
        service(JOIN_LINK, 120).connect(request("JOIN", null, null), null, "Bearer good").block();
        service(JOIN_LINK, 120).connect(request("JOIN", null, null), "  ", "Bearer good").block();

        assertEquals(List.of("Bearer good", "Bearer good"), verifiedTokens);
    }

    @Test
    void aBadTokenIsUnauthenticated() {
        RtsError error = errorOf(service(JOIN_LINK, 120).connect(request("JOIN", null, null), "bad", null));
        assertEquals(Constants.ERR_UNAUTHENTICATED, error.code);
    }

    @Test
    void joinAsParticipantIsPassedOnToTheAccessCheck() {
        accessAnswer = new SessionAccess.Access("PARTICIPANT", "LIVE", null);
        Map<String, Object> result = service(JOIN_LINK, 120).connect(new LiveInteractionConnectRequest.Body("do_100",
                "b1", "do_300", "g1", "JOIN", null, null, "participant"), "good", null).block();
        assertEquals("PARTICIPANT", result.get(Constants.KEY_ROLE));
        assertEquals("DECK", result.get(Constants.KEY_VIEW));
        assertEquals("PARTICIPANT", asks.get(0).joinAs(), "any case");
        assertTrue(asks.get(0).asLearner());
        service(JOIN_LINK, 120).connect(request("JOIN", null, null), "good", null).block();
        assertNull(asks.get(1).joinAs(), "not asked: as before");
    }

    @Test
    void badRequestsAreRejectedBeforeTheTokenIsChecked() {
        LiveInteractionConnectService service = service(JOIN_LINK, 120);
        List<LiveInteractionConnectRequest.Body> bad = List.of(
                request("END", null, null),
                request("JOIN", "WALL", null),
                request("JOIN", null, "12ab56"),
                request("JOIN", null, "1234567"),
                new LiveInteractionConnectRequest.Body(null, "b1", "do_300", "g1", null, null, null),
                new LiveInteractionConnectRequest.Body("do_100", "b 1", "do_300", "g1", null, null, null),
                new LiveInteractionConnectRequest.Body("do_100", "b1", null, "g1", null, null, null),
                new LiveInteractionConnectRequest.Body("do_100", "b1", "do_300", "", null, null, null),
                new LiveInteractionConnectRequest.Body("do_100", "b1", "do_300", "g1", "LAUNCH", null, null,
                        "PARTICIPANT"),
                new LiveInteractionConnectRequest.Body("do_100", "b1", "do_300", "g1", "JOIN", null, null,
                        "COORDINATOR"));

        for (LiveInteractionConnectRequest.Body body : bad) {
            RtsError error = errorOf(service.connect(body, "good", null));
            assertEquals(ErrorCodes.INVALID_REQUEST, error.code, body.toString());
            assertEquals(Constants.MSG_CONNECT_INVALID, error.getMessage());
        }
        assertTrue(verifiedTokens.isEmpty());
    }

    @Test
    void nothingToJoinGivesLiveStatusAndMessageOnly() {
        accessAnswer = SessionAccess.Access.closed("ENDED", "This live interaction has ended");

        Map<String, Object> result = service(JOIN_LINK, 120).connect(request("JOIN", null, null), "good", null)
                .block();

        assertEquals(Map.of(Constants.KEY_LIVE_STATUS, "ENDED", Constants.KEY_MESSAGE,
                "This live interaction has ended"), result);
        assertTrue(storedPasses.isEmpty());
    }

    @Test
    void theUserRateLimitIsAnRtsError() {
        when(rateLimiter.checkValidate("pc1")).thenReturn(Mono.error(new RtsApiException(
                HttpStatus.TOO_MANY_REQUESTS, ErrorCodes.TOO_MANY_REQUESTS, "slow down")));

        RtsError error = errorOf(service(JOIN_LINK, 120).connect(request("JOIN", null, null), "good", null));

        assertEquals(ErrorCodes.TOO_MANY_REQUESTS, error.code);
        assertTrue(asks.isEmpty(), "access is not checked");
    }

    @Test
    void aJoinWithACodeIsRefusedWhileTheUserIsLockedOut() {
        when(rateLimiter.wrongCodeLocked("pc1", "{do_100:b1:do_300:g1}")).thenReturn(Mono.just(true));
        when(rateLimiter.wrongCodeLocked(anyString(), anyString())).thenReturn(Mono.just(true));

        RtsError error = errorOf(service(JOIN_LINK, 120).connect(request("JOIN", null, "123456"), "good", null));

        assertEquals(ErrorCodes.TOO_MANY_REQUESTS, error.code);
        assertEquals(Constants.MSG_TOO_MANY_WRONG_CODES, error.getMessage());
        assertTrue(asks.isEmpty());
    }

    @Test
    void theLockOutIsCheckedOnlyForAJoinWithACode() {
        service(JOIN_LINK, 120).connect(request("LAUNCH", null, "123456"), "good", null).block();
        service(JOIN_LINK, 120).connect(request("JOIN", null, null), "good", null).block();

        verify(rateLimiter, never()).wrongCodeLocked(anyString(), anyString());
    }

    @Test
    void aWrongCodeIsCountedTowardsTheLockOut() {
        accessError = new RtsError(ErrorCodes.INVALID_CODE, "wrong code");

        RtsError error = errorOf(service(JOIN_LINK, 120).connect(request("JOIN", null, "123456"), "good", null));

        assertEquals(ErrorCodes.INVALID_CODE, error.code);
        verify(rateLimiter).recordWrongCode(anyString(), anyString());
    }

    @Test
    void otherAccessErrorsAreNotCountedAsWrongCodes() {
        accessError = new RtsError(ErrorCodes.NOT_ENROLLED, "not enrolled");

        RtsError error = errorOf(service(JOIN_LINK, 120).connect(request("JOIN", null, "123456"), "good", null));

        assertEquals(ErrorCodes.NOT_ENROLLED, error.code);
        verify(rateLimiter, never()).recordWrongCode(anyString(), anyString());
    }

    @Test
    void unexpectedErrorsBecomeTryAgain() {
        accessError = new IllegalStateException("Cassandra down");

        RtsError error = errorOf(service(JOIN_LINK, 120).connect(request("JOIN", null, null), "good", null));

        assertEquals(ErrorCodes.TRY_AGAIN, error.code);
        assertEquals(Constants.MSG_CONNECT_TRY_AGAIN, error.getMessage());
        assertFalse(error.getMessage().contains("Cassandra"), "no internal detail");
    }

    @Test
    void theJoinLinkEncodesTheIds() {
        String link = service(JOIN_LINK, 120).buildJoinLink(new RoomKeys.Ids("do 1", "b&1", "s", "g"), "1");
        assertEquals("https://portal.example/join?programId=do+1&batchId=b%261&sessionId=s"
                + "&rtsQuestionGroupId=g&code=1", link);
    }
}
