package com.igot.cb.websocket.core;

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
 * <p>{@code /ws?pass=...} (Tech Design 4.4): who the socket is (user, name, role, view) and which room (ids, roomKey)
 * come only from the one-time pass that #14 validate wrote, used up here. A missing, used or expired pass: ERROR
 * UNAUTHORIZED, then close 4401, so the client calls #14 again for a new one. A coordinator may reconnect with
 * {@code /ws?resume=...} (the resume token from its SESSION_STATE) instead.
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
        if (q.get(ResumeTokens.PARAM) != null) {
            // coordinator reconnect without #14 validate: the token stands for the original pass
            return resumes.take(q.get(ResumeTokens.PARAM))
                    .map(Optional::of).defaultIfEmpty(Optional.empty())
                    .onErrorResume(e -> {
                        log.warn("Resume token check failed: {}", e.toString());
                        return Mono.just(Optional.empty());
                    })
                    .flatMap(r -> r.isPresent() ? handle(session, r.get().pass(), r.get().firstIssuedOn())
                            : refuse(session, ResumeTokens.RESUME_INVALID, ResumeTokens.MSG_RESUME_INVALID));
        }
        return passes.take(q.get("pass"))
                .map(p -> Optional.of(p)).defaultIfEmpty(Optional.empty())
                .onErrorResume(e -> {
                    log.warn("Join pass check failed: {}", e.toString());
                    return Mono.just(Optional.empty());
                })
                .flatMap(p -> p.isPresent() ? handle(session, p.get(), System.currentTimeMillis())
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
    private Mono<Void> handle(WebSocketSession session, AuthStore.Pass pass, long firstIssuedOn) {
        RoomKeys.Ids ids = pass.ids();
        String code = pass.roomKey() != null ? pass.roomKey() : ids.roomKey();
        String userId = pass.userId();
        String role = pass.role();
        String name = pass.name();
        boolean coordinator = AuthStore.COORDINATOR.equalsIgnoreCase(role);
        boolean stage = coordinator && AuthStore.STAGE.equalsIgnoreCase(pass.view());
        if (code == null || code.isBlank()) {
            stats.rejected.increment();
            return session.send(Mono.just(session.textMessage(new String(frames.error(null, "BAD_MESSAGE",
                    "programId, batchId, sessionId and groupId (or roomKey) are required")))))
                    .then(session.close(CloseStatus.POLICY_VIOLATION));
        }

        Conn c = new Conn(session, code, ids, userId, name, coordinator, stage, ws.sendQueue(), stats);
        Mono<Void> resume = !coordinator ? Mono.empty()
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
        boolean logIt = ws.logConnections();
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
