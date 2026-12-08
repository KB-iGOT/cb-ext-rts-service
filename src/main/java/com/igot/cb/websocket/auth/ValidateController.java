package com.igot.cb.websocket.auth;

import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.support.RateLimiter;

import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.IdentityVerifier;
import com.igot.cb.websocket.store.RoomKeys;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.common.ApiResponses;
import com.igot.cb.rtsapi.common.Constants;
import static com.igot.cb.websocket.core.Frames.map;

import com.igot.cb.websocket.auth.AuthStore.Pass;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * #14 validate (Tech Design 4.4, 7.5), in the REST module of this service: called before every WebSocket connection
 * and reconnection. Checks the caller's token, then {@link SessionAccess} (batch, session, link row, role or
 * enrolment; LAUNCH sets LIVE once), writes a one-time pass to Redis and returns it. The WebSocket module accepts only
 * that pass. Path: {@code /rtsapi/v1/program/{p}/batch/{b}/session/{s}/groups/{g}/validate} (portal:
 * /apis/proxies/v8/rtsapi/v1/… through uiproxy; app: /api/rtsapi/v1/… through Kong).
 */
@RestController
public class ValidateController {

    private static final Logger log = LoggerFactory.getLogger(ValidateController.class);
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9_.:-]{1,128}");
    private static final Pattern CODE = Pattern.compile("[0-9]{6}");
    /** #14 in the API contract (ids in the body); same /rts/v1 prefix as the REST APIs. */
    static final String VALIDATE_PATH = "/rts/v1/batch/session/groups/validate";
    private static final List<String> ACTIONS = List.of(AuthStore.LAUNCH, AuthStore.JOIN);

    /**
     * {"request": {"programId": "do_…", "batchId": "…", "sessionId": "do_…", "groupId": "do_…", "action": "LAUNCH" |
     * "JOIN", "view": "DECK" | "STAGE", "rtsCode": "482761"}}. The ids are those of where it runs (the batch session);
     * an interaction reused from another session of the program is found by RTS. The ids are only read from the body
     * on the body route (#14); on the older path route they come from the path.
     */
    public record ValidateRequest(Body request) {
        public record Body(String programId, String batchId, String sessionId, String groupId, String action,
                String view, String rtsCode) {
        }
    }

    private final JoinPasses passes;
    private final IdentityVerifier identity;
    private final SessionAccess access;
    private final RtsSettings settings;
    /** Per-user validate limit and the wrong join code lockout (rtsapi.rate-limit.*). */
    private final RateLimiter limiter;
    /** Template of qrData (rts.auth.join-link); empty = no qrData. */
    private final String joinLink;
    /** Pixel size of qrImage (rts.auth.qr-size); 0 = no qrImage. */
    private final int qrSize;

    public ValidateController(JoinPasses passes, IdentityVerifier identity, SessionAccess access,
            RtsSettings settings, RateLimiter limiter, @Value("${rts.auth.join-link:}") String joinLink,
            @Value("${rts.auth.qr-size:300}") int qrSize) {
        this.limiter = limiter;
        this.joinLink = joinLink;
        this.qrSize = qrSize;
        this.passes = passes;
        this.identity = identity;
        this.access = access;
        this.settings = settings;
    }

    /** For the demo page: whether sockets need passes, and which kind of token to send. */
    @GetMapping("/auth-config")
    public Map<String, Object> config() {
        RtsSettings.Jwt jwt = settings.auth().jwt();
        boolean demo = "demo".equals(settings.auth().identity());
        List<String> pc = jwt == null || jwt.coordinatorRoles() == null ? List.of() : jwt.coordinatorRoles();
        return map("mode", passes.enabled() ? "pass" : "dev", "identity", settings.auth().identity(),
                "roleClaim", demo && jwt != null ? jwt.roleClaim() : null,
                "coordinatorRole", demo && !pc.isEmpty() ? pc.get(0).trim() : null);
    }

    /** #14 (contract): POST /rts/v1/batch/session/groups/validate, ids in the body. */
    @PostMapping(VALIDATE_PATH)
    public Mono<ResponseEntity<Map<String, Object>>> validate(
            @RequestHeader(name = "x-authenticated-user-token", required = false) String userToken,
            @RequestHeader(name = "Authorization", required = false) String authorization,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            @RequestBody(required = false) ValidateRequest body) {
        ValidateRequest.Body req = body(body);
        return validate(req.programId(), req.batchId(), req.sessionId(), req.groupId(), userToken, authorization, req,
                ApiResponses.msgId(requestId));
    }

    /**
     * Older route, ids in the path (the demo page and load tools use it). Same checks and answer as {@link
     * #validate(String, String, ValidateRequest)}; ids in the body are ignored here.
     */
    @PostMapping("/rtsapi/v1/program/{programId}/batch/{batchId}/session/{sessionId}/groups/{groupId}/validate")
    public Mono<ResponseEntity<Map<String, Object>>> validateByPath(@PathVariable String programId,
            @PathVariable String batchId, @PathVariable String sessionId, @PathVariable String groupId,
            @RequestHeader(name = "x-authenticated-user-token", required = false) String userToken,
            @RequestHeader(name = "Authorization", required = false) String authorization,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            @RequestBody(required = false) ValidateRequest body) {
        return validate(programId, batchId, sessionId, groupId, userToken, authorization, body(body),
                ApiResponses.msgId(requestId));
    }

    private static ValidateRequest.Body body(ValidateRequest body) {
        return body == null || body.request() == null
                ? new ValidateRequest.Body(null, null, null, null, null, null, null) : body.request();
    }

    private Mono<ResponseEntity<Map<String, Object>>> validate(String programId, String batchId, String sessionId,
            String groupId, String userToken, String authorization, ValidateRequest.Body req, String msgId) {
        String action = req.action() == null ? AuthStore.JOIN : req.action().toUpperCase();
        String view = req.view() == null ? AuthStore.DECK : req.view().toUpperCase();
        RoomKeys.Ids ids = new RoomKeys.Ids(programId, batchId, sessionId, groupId);
        if (!validId(programId) || !validId(batchId) || !validId(sessionId) || !validId(groupId)
                || !ACTIONS.contains(action)
                || (req.rtsCode() != null && !CODE.matcher(req.rtsCode()).matches())
                || !(AuthStore.DECK.equals(view) || AuthStore.STAGE.equals(view))) {
            return Mono.just(error(new RtsError("RTS_INVALID_REQUEST",
                    "action must be LAUNCH or JOIN, view DECK or STAGE; ids and rtsCode well formed"), msgId));
        }
        if (!passes.enabled()) {
            return Mono.just(error(new RtsError("RTS_INVALID_REQUEST", "rts.auth.mode=dev: no passes"), msgId));
        }
        String token = userToken != null && !userToken.isBlank() ? "Bearer " + userToken.trim() : authorization;
        return identity.verify(token)
                .flatMap(who -> limits(who, ids, action, req.rtsCode())
                        .then(Mono.defer(() -> access.check(who, ids, new SessionAccess.Ask(action, view,
                                req.rtsCode(), token))))
                        .onErrorResume(RtsError.class, e -> ErrorCodes.INVALID_CODE.equals(e.code)
                                ? limiter.recordWrongCode(who.userId(), ids.roomKey()).then(Mono.error(e))
                                : Mono.error(e))
                        .flatMap(a -> {
                    String roomKey = ids.roomKey();
                    String passView = AuthStore.COORDINATOR.equals(a.role()) ? view : AuthStore.DECK;
                    Pass p = new Pass(who.userId(), who.name(), a.role(), passView, programId, batchId, sessionId,
                            groupId, roomKey);
                    String qrData = qrData(ids, a.rtsCode());
                    return Mono.zip(passes.issue(p), qrImage(qrData)).map(t -> {
                        String pass = t.getT1();
                        String qrImage = t.getT2().isEmpty() ? null : t.getT2();
                        log.info("Pass for {} as {} {} in room {} ({})", who.userId(), a.role(), passView, roomKey,
                                action);
                        return ResponseEntity.ok(envelope(msgId, "OK", null, null, map("pass", pass,
                                "expiresIn", passes.passTtl().toSeconds(), "wsUrl", settings.auth().wsUrl(),
                                "role", a.role(), "view", passView, "liveStatus", a.liveStatus(),
                                "launchedOn", a.launchedOn() == null ? null : Instant.ofEpochMilli(a.launchedOn())
                                        .toString(),
                                "userName", who.name(), "roomKey", roomKey, "title", a.title(),
                                "qrData", qrData, "qrImage", qrImage, "rtsCode", a.rtsCode(),
                                "updatedOn", a.updatedOn() == null ? null : Instant.ofEpochMilli(a.updatedOn())
                                        .toString())));
                    });
                }))
                .onErrorResume(RtsError.class, e -> Mono.just(error(e, msgId)))
                .onErrorResume(e -> {
                    log.warn("Validate for {} failed: {}", ids.roomKey(), e.toString());
                    return Mono.just(error(new RtsError("RTS_TRY_AGAIN", "Temporary problem, please retry"), msgId));
                });
    }

    /**
     * Before LAUNCH / JOIN is checked: at most rtsapi.rate-limit.validate-per-minute calls per user (429), and a JOIN
     * with a code is refused (429) while the user is locked out for this room after too many wrong codes.
     */
    private Mono<Void> limits(IdentityVerifier.Identity who, RoomKeys.Ids ids, String action, String rtsCode) {
        Mono<Void> perUser = limiter.checkValidate(who.userId())
                .onErrorMap(RtsApiException.class, e -> new RtsError(e.code(), e.getMessage()));
        if (!AuthStore.JOIN.equals(action) || rtsCode == null) {
            return perUser;
        }
        return perUser.then(limiter.wrongCodeLocked(who.userId(), ids.roomKey())
                .flatMap(locked -> locked
                        ? Mono.<Void>error(new RtsError(ErrorCodes.TOO_MANY_REQUESTS,
                                Constants.MSG_TOO_MANY_WRONG_CODES))
                        : Mono.<Void>empty()));
    }

    /**
     * The join link for the QR and the app's deep link, from rts.auth.join-link; only when there is a code (it is given
     * to coordinators only, once launched).
     */
    String qrData(RoomKeys.Ids ids, String code) {
        if (code == null || joinLink == null || joinLink.isBlank()) {
            return null;
        }
        return joinLink.replace("{programId}", encode(ids.programId())).replace("{batchId}", encode(ids.batchId()))
                .replace("{sessionId}", encode(ids.sessionId())).replace("{groupId}", encode(ids.groupId()))
                .replace("{code}", encode(code));
    }

    /**
     * qrData drawn as a PNG data URI (for portals that show an image rather than draw the QR), on a worker thread (CPU
     * and first-use ImageIO set-up stay off the event loop). "" when there is no qrData or the image could not be made
     * (logged; the response then has qrData only).
     */
    Mono<String> qrImage(String qrData) {
        if (qrData == null || qrSize <= 0) {
            return Mono.just("");
        }
        return Mono.fromCallable(() -> QrImages.pngDataUri(qrData, qrSize))
                .subscribeOn(Schedulers.boundedElastic())
                .onErrorResume(e -> {
                    log.warn("QR image not made: {}", e.toString());
                    return Mono.just("");
                });
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static boolean validId(String id) {
        return id != null && ID.matcher(id).matches();
    }

    private static ResponseEntity<Map<String, Object>> error(RtsError e, String msgId) {
        String code = "UNAUTHENTICATED".equals(e.code) ? ErrorCodes.UNAUTHORIZED : e.code;
        HttpStatus status = switch (code) {
            case ErrorCodes.UNAUTHORIZED -> HttpStatus.UNAUTHORIZED;
            case ErrorCodes.FORBIDDEN, ErrorCodes.NOT_ENROLLED -> HttpStatus.FORBIDDEN;
            case ErrorCodes.NOT_FOUND -> HttpStatus.NOT_FOUND;
            case ErrorCodes.SESSION_NOT_LIVE, ErrorCodes.RUN_ENDED, ErrorCodes.BATCH_CLOSED,
                    ErrorCodes.BATCH_NOT_STARTED, ErrorCodes.GROUP_DELETED, ErrorCodes.CONFLICT -> HttpStatus.CONFLICT;
            case ErrorCodes.TRY_AGAIN -> HttpStatus.SERVICE_UNAVAILABLE;
            case ErrorCodes.TOO_MANY_REQUESTS -> HttpStatus.TOO_MANY_REQUESTS;
            default -> HttpStatus.BAD_REQUEST;
        };
        return ResponseEntity.status(status).body(envelope(msgId, "FAILED", code, e.getMessage(), null));
    }

    /**
     * The platform envelope (Tech Design 7.1), as the REST APIs write it: resmsgid = this response's id, msgid = the
     * caller's X-Request-ID (if safe) else a new id.
     */
    private static Map<String, Object> envelope(String msgId, String status, String err, String errmsg,
            Map<String, Object> result) {
        Map<String, Object> params = new java.util.LinkedHashMap<>();
        params.put(Constants.KEY_RESMSGID, UUID.randomUUID().toString());
        params.put(Constants.KEY_MSGID, msgId);
        params.put("status", "OK".equals(status) ? "SUCCESSFUL" : "FAILED");
        params.put("err", err);
        params.put("errmsg", errmsg);
        Map<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("id", "api.rts.validate");
        m.put("ver", "v1");
        m.put("ts", Instant.now().toString());
        m.put("params", params);
        m.put("responseCode", "OK".equals(status) ? "OK" : err);
        m.put("result", result == null ? Map.of() : result);
        return m;
    }
}
