package com.igot.cb.websocket.auth;

import com.igot.cb.IdentityVerifier;
import com.igot.cb.websocket.store.RoomKeys;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.RtsSettings;
import static com.igot.cb.websocket.core.Frames.map;

import com.igot.cb.websocket.auth.AuthStore.Pass;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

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
    private static final List<String> ACTIONS = List.of("LAUNCH", "JOIN");

    /** {"request": {"action": "LAUNCH" | "JOIN", "view": "DECK" | "STAGE", "rtsCode": "482761"}} */
    public record ValidateRequest(Body request) {
        public record Body(String action, String view, String rtsCode) {
        }
    }

    private final JoinPasses passes;
    private final IdentityVerifier identity;
    private final SessionAccess access;
    private final RtsSettings settings;

    public ValidateController(JoinPasses passes, IdentityVerifier identity, SessionAccess access,
            RtsSettings settings) {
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

    @PostMapping("/rtsapi/v1/program/{programId}/batch/{batchId}/session/{sessionId}/groups/{groupId}/validate")
    public Mono<ResponseEntity<Map<String, Object>>> validate(@PathVariable String programId,
            @PathVariable String batchId, @PathVariable String sessionId, @PathVariable String groupId,
            @RequestHeader(name = "x-authenticated-user-token", required = false) String userToken,
            @RequestHeader(name = "Authorization", required = false) String authorization,
            @RequestBody(required = false) ValidateRequest body) {
        ValidateRequest.Body req = body == null || body.request() == null
                ? new ValidateRequest.Body(null, null, null) : body.request();
        String action = req.action() == null ? "JOIN" : req.action().toUpperCase();
        String view = req.view() == null ? AuthStore.DECK : req.view().toUpperCase();
        RoomKeys.Ids ids = new RoomKeys.Ids(programId, batchId, sessionId, groupId);
        if (!ID.matcher(programId).matches() || !ID.matcher(batchId).matches() || !ID.matcher(sessionId).matches()
                || !ID.matcher(groupId).matches() || !ACTIONS.contains(action)
                || !(AuthStore.DECK.equals(view) || AuthStore.STAGE.equals(view))) {
            return Mono.just(error(new RtsError("RTS_INVALID_REQUEST",
                    "action must be LAUNCH or JOIN, view DECK or STAGE")));
        }
        if (!passes.enabled()) {
            return Mono.just(error(new RtsError("RTS_INVALID_REQUEST", "rts.auth.mode=dev: no passes")));
        }
        String token = userToken != null && !userToken.isBlank() ? "Bearer " + userToken.trim() : authorization;
        return identity.verify(token)
                .flatMap(who -> access.check(who, ids, action, view, req.rtsCode()).flatMap(a -> {
                    String roomKey = ids.roomKey();
                    String passView = AuthStore.COORDINATOR.equals(a.role()) ? view : AuthStore.DECK;
                    Pass p = new Pass(who.userId(), who.name(), a.role(), passView, programId, batchId, sessionId,
                            groupId, roomKey);
                    return passes.issue(p).map(pass -> {
                        log.info("Pass for {} as {} {} in room {} ({})", who.userId(), a.role(), passView, roomKey,
                                action);
                        return ResponseEntity.ok(envelope("OK", null, null, map("pass", pass,
                                "expiresIn", passes.passTtl().toSeconds(), "wsUrl", settings.auth().wsUrl(),
                                "role", a.role(), "view", passView, "liveStatus", a.liveStatus(),
                                "launchedOn", a.launchedOn() == null ? null : Instant.ofEpochMilli(a.launchedOn())
                                        .toString(),
                                "userName", who.name(), "roomKey", roomKey)));
                    });
                }))
                .onErrorResume(RtsError.class, e -> Mono.just(error(e)))
                .onErrorResume(e -> {
                    log.warn("Validate for {} failed: {}", ids.roomKey(), e.toString());
                    return Mono.just(error(new RtsError("RTS_TRY_AGAIN", "Temporary problem, please retry")));
                });
    }

    private static ResponseEntity<Map<String, Object>> error(RtsError e) {
        String code = "UNAUTHENTICATED".equals(e.code) ? "RTS_UNAUTHORIZED" : e.code;
        HttpStatus status = switch (code) {
            case "RTS_UNAUTHORIZED" -> HttpStatus.UNAUTHORIZED;
            case "RTS_FORBIDDEN", "RTS_NOT_ENROLLED" -> HttpStatus.FORBIDDEN;
            case "RTS_NOT_FOUND" -> HttpStatus.NOT_FOUND;
            case "RTS_SESSION_NOT_LIVE", "RTS_RUN_ENDED", "RTS_BATCH_CLOSED" -> HttpStatus.CONFLICT;
            case "RTS_TRY_AGAIN" -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.BAD_REQUEST;
        };
        return ResponseEntity.status(status).body(envelope("FAILED", code, e.getMessage(), null));
    }

    /** The platform envelope (Tech Design 7.1). */
    private static Map<String, Object> envelope(String status, String err, String errmsg, Map<String, Object> result) {
        Map<String, Object> params = new java.util.LinkedHashMap<>();
        params.put("msgid", UUID.randomUUID().toString());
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
