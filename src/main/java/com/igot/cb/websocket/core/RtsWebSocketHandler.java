package com.igot.cb.websocket.core;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.websocket.auth.AuthStore;
import com.igot.cb.websocket.auth.JoinPasses;
import com.igot.cb.websocket.auth.ResumeTokens;
import com.igot.cb.websocket.store.RoomKeys;
import com.igot.cb.RtsSettings;
import com.igot.cb.websocket.store.SessionStore;
import com.igot.cb.websocket.stats.Stats;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.CloseStatus;
import org.springframework.web.reactive.socket.WebSocketHandler;
import org.springframework.web.reactive.socket.WebSocketMessage;
import org.springframework.web.reactive.socket.WebSocketSession;
import org.springframework.web.util.UriComponentsBuilder;
import reactor.core.publisher.Mono;

/**
 * One call per socket: read who it is, join the room, process frames in order, clean up.
 * Any pod can serve any socket: the room state is in the {@link SessionStore}.
 *
 * <p>rts.auth.mode=pass (default, Tech Design 4.4): {@code /ws?pass=...}; who the socket is (user, name, role, view)
 * and which room (ids, roomKey) come only from the one-time pass that #14 validate wrote, used up here. A missing,
 * used or expired pass: ERROR UNAUTHORIZED, then close 4401, so the client calls #14 again for a new one.
 *
 * <p>rts.auth.mode=dev (local and load tests only, no checks):
 * {@code /ws?programId=P1&batchId=B1&sessionId=S1&rtsQuestionGroupId=grp_A&userId=asha&role=PARTICIPANT&name=Asha} (add
 * {@code view=STAGE} for Stage View), or {@code roomKey=...} instead of the four ids. The old
 * {@code ?room=&clientId=&role=trainer|learner} form still works there for scripts/poc_test.py and
 * scripts/pod_load_test.py.
 */
@Component
public class RtsWebSocketHandler implements WebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(RtsWebSocketHandler.class);
    static final CloseStatus LIMIT = new CloseStatus(4429, "PARTICIPANT_LIMIT_REACHED");
    static final CloseStatus UNAUTHORIZED = new CloseStatus(4401, "UNAUTHORIZED");
    private static final CloseStatus TRY_AGAIN = new CloseStatus(1011, "TRY_AGAIN");

    private final SessionManager manager;
    private final Stats stats;
    private final Frames frames;
    private final RtsSettings.Ws ws;
    private final JoinPasses passes;
    private final ResumeTokens resumes;
    private final String pod;

    public RtsWebSocketHandler(SessionManager manager, Stats stats, Frames frames, RtsSettings settings,
            JoinPasses passes, ResumeTokens resumes, @Value("${pod.name}") String pod) {
        this.manager = manager;
        this.passes = passes;
        this.resumes = resumes;
        this.stats = stats;
        this.frames = frames;
        this.ws = settings.ws();
        this.pod = pod;
    }

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        stats.handshakes.increment();
        // decoded like a form: "Ravi+Kumar" and "Ravi%20Kumar" both become "Ravi Kumar" (browsers send "+")
        Map<String, String> q = new java.util.HashMap<>();
        UriComponentsBuilder.fromUri(session.getHandshakeInfo().getUri()).build().getQueryParams().toSingleValueMap()
                .forEach((k, v) -> q.put(k, v == null ? null : java.net.URLDecoder.decode(v, StandardCharsets.UTF_8)));
        if (!passes.enabled()) {
            return handle(session, q, null, 0L);
        }
        if (q.get(ResumeTokens.PARAM) != null) {
            // coordinator reconnect without #14 validate: the token stands for the original pass
            return resumes.take(q.get(ResumeTokens.PARAM))
                    .map(Optional::of).defaultIfEmpty(Optional.empty())
                    .onErrorResume(e -> {
                        log.warn("Resume token check failed: {}", e.toString());
                        return Mono.just(Optional.empty());
                    })
                    .flatMap(r -> r.isPresent() ? handle(session, q, r.get().pass(), r.get().firstIssuedOn())
                            : refuse(session, ResumeTokens.RESUME_INVALID, ResumeTokens.MSG_RESUME_INVALID));
        }
        return passes.take(q.get("pass"))
                .map(p -> Optional.of(p)).defaultIfEmpty(Optional.empty())
                .onErrorResume(e -> {
                    log.warn("Join pass check failed: {}", e.toString());
                    return Mono.just(Optional.empty());
                })
                .flatMap(p -> p.isPresent() ? handle(session, q, p.get(), System.currentTimeMillis())
                        : refuse(session));
    }

    private Mono<Void> refuse(WebSocketSession session) {
        return refuse(session, "UNAUTHORIZED", "Join pass missing, invalid, expired or already used");
    }

    /**
     * A missing, used or expired pass gets ERROR UNAUTHORIZED, a bad resume token ERROR RESUME_INVALID; then close
     * 4401 (call #14 again for a new pass).
     */
    private Mono<Void> refuse(WebSocketSession session, String code, String message) {
        stats.rejected.increment();
        log.info("WebSocket refused ({}), from {}", code, session.getHandshakeInfo().getRemoteAddress());
        return session.send(Mono.just(session.textMessage(new String(frames.error(null, code, message)))))
                .then(session.close(UNAUTHORIZED));
    }

    /** firstIssuedOn: when #14 issued the original pass (the resume cap counts from there). */
    private Mono<Void> handle(WebSocketSession session, Map<String, String> q, AuthStore.Pass pass,
            long firstIssuedOn) {
        boolean legacy = pass == null && q.containsKey("room") && !q.containsKey("roomKey")
                && !q.containsKey("rtsCode") && !q.containsKey(Constants.KEY_GROUP_ID);
        String code;
        RoomKeys.Ids ids;
        String userId;
        String role;
        String name;
        String view;
        if (pass != null) {
            ids = pass.ids();
            code = pass.roomKey() != null ? pass.roomKey() : ids.roomKey();
            userId = pass.userId();
            role = pass.role();
            name = pass.name();
            view = pass.view();
        } else if (legacy) {
            ids = null;
            code = q.get("room");
            userId = q.getOrDefault("clientId", "unknown");
            role = q.getOrDefault("role", "PARTICIPANT");
            name = userId;
            view = AuthStore.DECK;
        } else {
            ids = new RoomKeys.Ids(q.get("programId"), q.get("batchId"), q.get("sessionId"),
                    q.get(Constants.KEY_GROUP_ID));
            // rtsCode=: older load tools (scripts/k6-rts-load.js, loadgen) name the room directly
            code = q.containsKey("roomKey") ? q.get("roomKey")
                    : q.containsKey("rtsCode") ? q.get("rtsCode") : ids.roomKey();
            userId = q.getOrDefault("userId", "unknown");
            role = q.getOrDefault("role", AuthStore.PARTICIPANT);
            name = q.getOrDefault("name", userId);
            view = q.getOrDefault("view", AuthStore.DECK);
        }
        boolean coordinator = role.equalsIgnoreCase(AuthStore.COORDINATOR) || role.equalsIgnoreCase("trainer");
        boolean stage = coordinator && AuthStore.STAGE.equalsIgnoreCase(view);
        if (code == null || code.isBlank()) {
            stats.rejected.increment();
            return session.send(Mono.just(session.textMessage(new String(frames.error(null, "BAD_MESSAGE",
                    "programId, batchId, sessionId and groupId (or roomKey) are required")))))
                    .then(session.close(CloseStatus.POLICY_VIOLATION));
        }

        Conn c = new Conn(session, code, ids, userId, name, coordinator, stage, legacy, ws.sendQueue(), stats);
        Mono<Void> resume = pass == null || !coordinator ? Mono.empty()
                : resumes.issue(pass, firstIssuedOn)
                        .doOnNext(r -> {
                            c.resumeToken = r.token();
                            c.resumeExpiresIn = r.expiresIn();
                        })
                        .onErrorResume(e -> {
                            log.warn("Resume token for {} not issued: {}", userId, e.toString());
                            return Mono.empty();
                        })
                        .then();
        return resume.then(manager.join(c))
                .onErrorResume(e -> {
                    log.warn("Join of {} to {} failed", userId, code, e);
                    return Mono.just(Boolean.FALSE).doOnNext(x -> c.lostByServer = true);
                })
                .flatMap(ok -> {
                    if (ok) {
                        return lifecycle(session, c, role);
                    }
                    stats.rejected.increment();
                    release(c, true);
                    boolean full = !c.lostByServer;
                    c.send(full ? manager.limitError()
                            : frames.error(null, "TRY_AGAIN", "Service busy, please reconnect"));
                    c.finish();
                    return session.send(c.outbound()).then(session.close(full ? LIMIT : TRY_AGAIN));
                });
    }

    private Mono<Void> lifecycle(WebSocketSession session, Conn c, String role) {
        stats.connected(c.coordinator);
        boolean logIt = c.legacy || ws.logConnections();
        if (logIt) {
            log.info("CONNECT pod={} client={} name={} role={} view={} room={} sessionId={}", pod, c.userId, c.name,
                    role, c.stage ? AuthStore.STAGE : AuthStore.DECK, c.code, session.getId());
        }

        AtomicReference<CloseStatus> closeStatus = new AtomicReference<>();
        session.closeStatus().subscribe(closeStatus::set, e -> { });

        // frames of one socket are handled strictly in order (a PC's PUSH can't overtake its own STOP)
        Mono<Void> inbound = session.receive()
                .doOnNext(m -> c.touch())
                .filter(m -> m.getType() == WebSocketMessage.Type.TEXT)
                .map(WebSocketMessage::getPayloadAsText)
                .concatMap(text -> manager.onFrame(c, text))
                .onErrorResume(e -> Mono.empty())
                // peer gone: stop the outbound side too
                .doFinally(sig -> c.finish())
                .then();
        // outbound completes when the survey ends or the socket closes; then close normally
        Mono<Void> outbound = session.send(c.outbound())
                .onErrorResume(e -> Mono.empty())
                .then(Mono.defer(() -> session.isOpen() ? session.close(CloseStatus.NORMAL) : Mono.empty()));

        Mono<Void> joined = manager.onJoined(c).onErrorResume(e -> {
            log.warn("Session state for {} in {} failed: {}", c.userId, c.code, e.toString());
            c.send(frames.error(null, "TRY_AGAIN", "Temporary problem, please reconnect"));
            c.lostByServer = true;
            c.finish();
            return Mono.empty();
        });
        return Mono.when(joined.then(inbound), outbound).doFinally(sig -> {
            stats.disconnected(c.coordinator);
            CloseStatus st = closeStatus.get();
            boolean clean = c.explicitLeave || c.ended || (!c.lostByServer && st != null
                    && (st.getCode() == 1000 || st.getCode() == 1001));
            String reason = clean ? "LEFT" : "CONNECTION_LOST";
            if (!clean) {
                stats.unexpectedCloses.increment();
            }
            if (logIt) {
                log.info("DISCONNECT pod={} client={} room={} reason={} close={}", pod, c.userId, c.code, reason, st);
            }
            release(c, clean);
            manager.onLeft(c, reason)
                    .subscribe(null, e -> log.warn("Leave of {} from {} failed: {}", c.userId, c.code, e.toString()));
        });
    }

    /** The socket's resume token: deleted after a clean close, kept for the PC wait grace after a lost one. */
    private void release(Conn c, boolean clean) {
        resumes.released(c.resumeToken, clean)
                .subscribe(null, e -> log.warn("Resume token release for {} failed: {}", c.userId, e.toString()));
    }
}
