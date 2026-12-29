package com.igot.cb.websocket.auth;

import static com.igot.cb.websocket.core.Frames.map;

import com.igot.cb.IdentityVerifier;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.support.RateLimiter;
import com.igot.cb.websocket.auth.AuthStore.Pass;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.websocket.store.RoomKeys;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * The connect API's work (LAUNCH or JOIN): checks the request, verifies the token, applies the rate limits, checks
 * access ({@link SessionAccess}) and issues a pass with the QR join link. Gives the response's result map, or fails
 * with an {@link RtsError}; {@link LiveInteractionConnectController} only turns that into the HTTP response.
 */
@Service
public class LiveInteractionConnectService {

    private static final Logger log = LoggerFactory.getLogger(LiveInteractionConnectService.class);
    private static final Pattern ID_PATTERN = Pattern.compile("[A-Za-z0-9_.:-]{1,128}");
    private static final Pattern RTS_CODE_PATTERN = Pattern.compile("\\d{6}");
    private static final List<String> ALLOWED_ACTIONS = List.of(AuthStore.LAUNCH, AuthStore.JOIN);

    private final JoinPasses joinPasses;
    private final IdentityVerifier identityVerifier;
    private final SessionAccess sessionAccess;
    private final RtsSettings settings;
    private final RateLimiter rateLimiter;
    private final String joinLinkTemplate;
    private final int qrImageSize;

    public LiveInteractionConnectService(JoinPasses joinPasses, IdentityVerifier identityVerifier,
            SessionAccess sessionAccess, RtsSettings settings, RateLimiter rateLimiter,
            @Value("${rts.auth.join-link:}") String joinLinkTemplate,
            @Value("${rts.auth.qr-size:300}") int qrImageSize) {
        this.joinPasses = joinPasses;
        this.identityVerifier = identityVerifier;
        this.sessionAccess = sessionAccess;
        this.settings = settings;
        this.rateLimiter = rateLimiter;
        this.joinLinkTemplate = joinLinkTemplate;
        this.qrImageSize = qrImageSize;
    }

    /**
     * LAUNCH (coordinator starts the live interaction) or JOIN (learner or coordinator enters it). Gives the result
     * map of the connect response; fails with an RtsError (unexpected errors become RTS_TRY_AGAIN).
     */
    public Mono<Map<String, Object>> connect(
            LiveInteractionConnectController.LiveInteractionConnectRequest.Body request, String userToken,
            String authorizationHeader) {
        String action = upperCaseOrDefault(request.action(), AuthStore.JOIN);
        String view = upperCaseOrDefault(request.view(), AuthStore.DECK);
        String rtsCode = request.rtsCode();
        String joinAs = request.joinAs() == null ? null : request.joinAs().toUpperCase();
        RoomKeys.Ids roomIds = new RoomKeys.Ids(request.programId(), request.batchId(), request.sessionId(),
                request.groupId());
        if (!isValidRequest(roomIds, action, view, rtsCode) || !isValidJoinAs(action, joinAs)) {
            return Mono.error(new RtsError(ErrorCodes.INVALID_REQUEST, Constants.MSG_CONNECT_INVALID));
        }
        String bearerToken = toBearerToken(userToken, authorizationHeader);
        SessionAccess.Ask ask = new SessionAccess.Ask(action, view, rtsCode, bearerToken, joinAs);
        return identityVerifier.verify(bearerToken)
                .flatMap(user -> checkAccess(user, roomIds, ask)
                        .flatMap(access -> access.isClosed()
                                ? Mono.just(notLiveResult(user, roomIds, action, access))
                                : issuePass(user, roomIds, view, action, access)))
                .onErrorMap(error -> !(error instanceof RtsError), error -> {
                    log.warn("Connect for {} failed: {}", roomIds.roomKey(), error.toString());
                    return new RtsError(ErrorCodes.TRY_AGAIN, Constants.MSG_CONNECT_TRY_AGAIN);
                });
    }

    private static String upperCaseOrDefault(String value, String defaultValue) {
        return value == null ? defaultValue : value.toUpperCase();
    }

    /** Ids well formed, action LAUNCH or JOIN, view DECK or STAGE, rtsCode (when given) 6 digits. */
    private static boolean isValidRequest(RoomKeys.Ids roomIds, String action, String view, String rtsCode) {
        boolean idsValid = isValidId(roomIds.programId()) && isValidId(roomIds.batchId())
                && isValidId(roomIds.sessionId()) && isValidId(roomIds.groupId());
        boolean rtsCodeValid = rtsCode == null || RTS_CODE_PATTERN.matcher(rtsCode).matches();
        boolean viewValid = AuthStore.DECK.equals(view) || AuthStore.STAGE.equals(view);
        return idsValid && ALLOWED_ACTIONS.contains(action) && rtsCodeValid && viewValid;
    }

    /** joinAs: absent, or PARTICIPANT on a JOIN (a launch is always the coordinator's). */
    private static boolean isValidJoinAs(String action, String joinAs) {
        return joinAs == null || (AuthStore.PARTICIPANT.equals(joinAs) && AuthStore.JOIN.equals(action));
    }

    private static boolean isValidId(String id) {
        return id != null && ID_PATTERN.matcher(id).matches();
    }

    /** The x-authenticated-user-token header wins; else the Authorization header as it is. */
    private static String toBearerToken(String userToken, String authorizationHeader) {
        return userToken != null && !userToken.isBlank()
                ? Constants.BEARER_PREFIX + userToken.trim() : authorizationHeader;
    }

    /** Rate limits, then batch / session / role checks; a wrong rtsCode is counted towards the lock. */
    private Mono<SessionAccess.Access> checkAccess(IdentityVerifier.Identity user, RoomKeys.Ids roomIds,
            SessionAccess.Ask ask) {
        return checkRateLimits(user, roomIds, ask.action(), ask.rtsCode())
                .then(Mono.defer(() -> sessionAccess.check(user, roomIds, ask)))
                .onErrorResume(RtsError.class, error -> ErrorCodes.INVALID_CODE.equals(error.code)
                        ? rateLimiter.recordWrongCode(user.userId(), roomIds.roomKey()).then(Mono.error(error))
                        : Mono.error(error));
    }

    private Mono<Void> checkRateLimits(IdentityVerifier.Identity user, RoomKeys.Ids roomIds, String action,
            String rtsCode) {
        Mono<Void> perUserLimit = rateLimiter.checkValidate(user.userId())
                .onErrorMap(RtsApiException.class, error -> new RtsError(error.code(), error.getMessage()));
        boolean joinWithCode = AuthStore.JOIN.equals(action) && rtsCode != null;
        if (!joinWithCode) {
            return perUserLimit;
        }
        return perUserLimit.then(rateLimiter.wrongCodeLocked(user.userId(), roomIds.roomKey())
                .flatMap(lockedOut -> Boolean.TRUE.equals(lockedOut)
                        ? Mono.<Void>error(new RtsError(ErrorCodes.TOO_MANY_REQUESTS,
                                Constants.MSG_TOO_MANY_WRONG_CODES))
                        : Mono.<Void>empty()));
    }

    /** Nothing to join or launch (ended, or not the session's day): liveStatus and message only, no pass. */
    private static Map<String, Object> notLiveResult(IdentityVerifier.Identity user, RoomKeys.Ids roomIds,
            String action, SessionAccess.Access access) {
        log.info("No pass for {} in {} ({}): {}", user.userId(), roomIds, action, access.liveStatus());
        return map(Constants.KEY_LIVE_STATUS, access.liveStatus(), Constants.KEY_MESSAGE, access.message());
    }

    /** Writes a one-time pass for the WebSocket and returns it with the room details and the QR join link. */
    private Mono<Map<String, Object>> issuePass(IdentityVerifier.Identity user, RoomKeys.Ids roomIds,
            String requestedView, String action, SessionAccess.Access access) {
        String roomKey = roomIds.roomKey();
        String passView = AuthStore.COORDINATOR.equals(access.role()) ? requestedView : AuthStore.DECK;
        Pass pass = new Pass(user.userId(), user.name(), access.role(), passView, roomIds.programId(),
                roomIds.batchId(), roomIds.sessionId(), roomIds.groupId(), roomKey);
        String joinLink = buildJoinLink(roomIds, access.rtsCode());
        return Mono.zip(joinPasses.issue(pass), buildQrImage(joinLink)).map(passIdAndQrImage -> {
            String passId = passIdAndQrImage.getT1();
            String qrImage = passIdAndQrImage.getT2().isEmpty() ? null : passIdAndQrImage.getT2();
            log.info("Pass for {} as {} {} in room {} ({})", user.userId(), access.role(), passView, roomKey, action);
            return map(Constants.KEY_PASS, passId,
                    Constants.KEY_EXPIRES_IN, joinPasses.passTtl().toSeconds(),
                    Constants.KEY_WS_URL, settings.auth().wsUrl(), Constants.KEY_ROLE, access.role(),
                    Constants.KEY_VIEW, passView, Constants.KEY_LIVE_STATUS, access.liveStatus(),
                    Constants.KEY_LAUNCHED_ON, toIsoTime(access.launchedOn()), Constants.KEY_USER_NAME, user.name(),
                    Constants.KEY_ROOM_KEY, roomKey, Constants.KEY_TITLE, access.title(),
                    Constants.KEY_QR_DATA, joinLink, Constants.KEY_QR_IMAGE, qrImage,
                    Constants.KEY_RTS_CODE, access.rtsCode(), Constants.KEY_UPDATED_ON, toIsoTime(access.updatedOn()));
        });
    }

    private static String toIsoTime(Long epochMillis) {
        return epochMillis == null ? null : Instant.ofEpochMilli(epochMillis).toString();
    }

    /** rts.auth.join-link with the ids and the rtsCode filled in; null when there is no code or no template. */
    String buildJoinLink(RoomKeys.Ids roomIds, String rtsCode) {
        if (rtsCode == null || joinLinkTemplate == null || joinLinkTemplate.isBlank()) {
            return null;
        }
        return joinLinkTemplate.replace(Constants.JOIN_LINK_PROGRAM_ID, urlEncode(roomIds.programId()))
                .replace(Constants.JOIN_LINK_BATCH_ID, urlEncode(roomIds.batchId()))
                .replace(Constants.JOIN_LINK_SESSION_ID, urlEncode(roomIds.sessionId()))
                .replace(Constants.JOIN_LINK_GROUP_ID, urlEncode(roomIds.groupId()))
                .replace(Constants.JOIN_LINK_CODE, urlEncode(rtsCode));
    }

    /** PNG data URI of the join link's QR code; empty when there is no link or making it fails. */
    Mono<String> buildQrImage(String joinLink) {
        if (joinLink == null || qrImageSize <= 0) {
            return Mono.just("");
        }
        return Mono.fromCallable(() -> QrImages.pngDataUri(joinLink, qrImageSize))
                .subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(error -> {
                    log.warn("QR image not made: {}", error.toString());
                    return Mono.just("");
                });
    }

    private static String urlEncode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}
