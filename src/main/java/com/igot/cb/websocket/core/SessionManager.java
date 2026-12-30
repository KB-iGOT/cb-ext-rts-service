package com.igot.cb.websocket.core;

import static com.igot.cb.websocket.core.Responders.PUSH_ID;
import static com.igot.cb.websocket.core.Responders.USER_ID;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.websocket.presence.PodPresence;
import com.igot.cb.websocket.events.RoomEvents;
import com.igot.cb.websocket.events.RunEndRecorder;
import com.igot.cb.websocket.store.RoomKeys;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.RtsSettings;
import com.igot.cb.websocket.store.SessionBus;
import com.igot.cb.websocket.store.SessionStore;

import com.igot.cb.websocket.store.SessionView;
import com.igot.cb.websocket.store.Words;
import com.igot.cb.websocket.stats.Stats;
import static com.igot.cb.websocket.core.Frames.map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.store.SessionBus.Event;
import com.igot.cb.websocket.store.SessionView.PushView;
import com.igot.cb.websocket.store.SessionView.Question;
import com.igot.cb.websocket.store.SessionView.Status;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.CloseStatus;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * The survey protocol (HLD §9). The survey state is in the {@link SessionStore} (Redis: shared by all pods);
 * this pod only holds its own sockets. A change is made in the store first, then announced on the
 * {@link SessionBus}; every pod with sockets of that survey writes the event to them. So any pod can serve
 * any PC or learner, and a pod restart does not lose a survey.
 */
@Component
public class SessionManager {

    private static final Logger log = LoggerFactory.getLogger(SessionManager.class);
    private static final Set<String> TYPES = Set.of("SINGLE", "MULTI", "TEXT", "WORD_CLOUD");
    /**
     * Question limits: 2-20 options, open-ended 300 characters, word cloud 3 words of 20. The same as
     * rtsapi.limits.min-options / max-options / max-chars-by-type (the question group API): change both together.
     */
    static final int MIN_OPTIONS = 2;
    static final int MAX_OPTIONS = 20;
    static final int TEXT_MAX_CHARS = 300;
    static final int WORD_MAX_CHARS = 20;
    static final int MAX_WORDS = 3;
    static final String ALL = "ALL";
    static final String PARTICIPANTS = "PARTICIPANTS";
    static final String COORDINATORS = "COORDINATORS";
    /** To the PC's controls only (not Stage View, which may be on a projector): who answered and when. */
    static final String ANSWER_RECEIVED = "ANSWER_RECEIVED";
    /**
     * A new question (KB-16819): learners and Stage View get the learners' copy (no correct answer: Stage View may be
     * on a projector); the coordinators' controls (Deck) get the coordinators' copy, so a co-trainer's Deck follows
     * the question another coordinator pushed.
     */
    static final String QUESTION_PUSHED = "QUESTION_PUSHED";
    static final String ROOM_ID = "roomId";
    static final String STATUS = "status";
    static final String CORRECT_OPTION_IDS = "correctOptionIds";
    static final String RECORDED = "RECORDED";
    static final String CONNECTED = "connected";
    static final String SESSION_STARTED = "SESSION_STARTED";
    static final String COORDINATOR_BACK = "COORDINATOR_BACK";

    private final SessionStore store;
    private final RoomEvents events;
    private final RunEndRecorder runEnds;
    private final SessionBus bus;
    private final PodPresence presence;
    private final Frames frames;
    private final ObjectMapper mapper;
    private final Stats stats;
    private final RtsSettings.Room room;
    private final RtsSettings.Ws ws;
    private final RtsSettings.Pod podSettings;
    /** This pod's name: every socket held here is on this pod (shown to clients and in logs). */
    private final String pod;
    private final Scheduler timers = Schedulers.newParallel("rts-timer", 2, true);
    private final List<Disposable> loops = new ArrayList<>();

    /** This pod's sockets by RTS code. */
    private final Map<String, Set<Conn>> local = new ConcurrentHashMap<>();
    /** Current question per room (with its correct answer), read once per pod per push, for answer validation. */
    private final Map<String, CachedPush> pushCache = new ConcurrentHashMap<>();
    /** Last known status per survey with sockets here (for /stats only). */
    private final Map<String, Status> statusCache = new ConcurrentHashMap<>();

    private record CachedPush(String pushId, Question question) {
    }

    public SessionManager(SessionStore store, RoomEvents events, SessionBus bus, PodPresence presence, Frames frames,
            ObjectMapper mapper, Stats stats, RtsSettings settings, RunEndRecorder runEnds,
            @Value("${pod.name}") String pod) {
        this.store = store;
        this.runEnds = runEnds;
        this.events = events;
        this.bus = bus;
        this.presence = presence;
        this.frames = frames;
        this.mapper = mapper;
        this.stats = stats;
        this.room = settings.room();
        this.ws = settings.ws();
        this.podSettings = settings.pod();
        this.pod = pod;
        bus.onEvent(this::deliver);
        stats.sessionSummary(this::summary);
        long live = room.liveStatsInterval().toMillis();
        loops.add(timers.schedulePeriodically(this::liveStatsTick, live, live, TimeUnit.MILLISECONDS));
        long ping = ws.pingInterval().toMillis();
        loops.add(timers.schedulePeriodically(this::pingSweep, ping, ping, TimeUnit.MILLISECONDS));
        presenceSweep();
        long beat = podSettings.heartbeat().toMillis();
        loops.add(timers.schedulePeriodically(this::presenceSweep, beat, beat, TimeUnit.MILLISECONDS));
        log.info("Session store: {} (pod {})", store.getClass().getSimpleName(), pod);
    }

    @PreDestroy
    void stop() {
        loops.forEach(Disposable::dispose);
        timers.dispose();
    }

    /** Pod shutting down: close every socket with 1001 so clients reconnect to another pod (state is kept). */
    public void closeAll() {
        int n = 0;
        for (Set<Conn> set : local.values()) {
            for (Conn c : set) {
                c.ended = true;
                c.close(CloseStatus.GOING_AWAY);
                n++;
            }
        }
        log.info("Shutdown: closed {} sockets", n);
    }

    byte[] limitError() {
        return frames.error(null, "PARTICIPANT_LIMIT_REACHED", "This survey already has the maximum participants");
    }

    // ================================================================ connect / disconnect

    /** Counts the socket in the survey (false = refused, participant limit) and subscribes this pod to it. */
    Mono<Boolean> join(Conn c) {
        // recorded before it is counted, so if this pod crashes right after, another pod still counts it out
        Mono<Boolean> admit = presence.add(c).then(store.rememberIds(c.code, c.ids)).then(c.stage ? Mono.just(true)
                        : c.coordinator ? store.pcJoin(c.code, c.connId).thenReturn(true)
                        : store.join(c.code, c.userId, c.name, room.maxParticipants()).map(n -> n >= 0));
        return admit.flatMap(ok -> {
            if (!ok) {
                return presence.remove(c).thenReturn(false);
            }
            c.joined = true;
            local.computeIfAbsent(c.code, k -> ConcurrentHashMap.newKeySet()).add(c);
            return bus.subscribe(c.code).thenReturn(true);
        });
    }

    /**
     * SESSION_STATE to the new socket. A PC (DECK) joining resumes a paused room (and starts it only when
     * start-on-pc-join is set; by default the room waits in WAITING, the lobby, until START_SESSION). A socket of an
     * ENDED room gets SESSION_STATE ENDED and is closed.
     */
    Mono<Void> onJoined(Conn c) {
        String code = c.code;
        if (c.coordinator) {
            return store.view(code).flatMap(v -> {
                if (c.stage || v.status() == Status.ENDED) {
                    return Mono.just(new Step(v, null));
                }
                if (v.status() == Status.PAUSED) {
                    return store.resume(code).map(r -> new Step(r, COORDINATOR_BACK)).defaultIfEmpty(new Step(v, null));
                }
                if (room.startOnPcJoin() && !v.running()) {
                    return store.start(code, c.userId)
                            .map(s -> new Step(s.view(), s.created() ? SESSION_STARTED : null));
                }
                return Mono.just(new Step(v, null));
            }).flatMap(step -> Mono.zip(store.connected(code), snapshot(c, step.view())).flatMap(t -> {
                SessionView v = step.view();
                long n = t.getT1();
                statusCache.put(code, v.status());
                c.send(state(c, v, n, null, t.getT2()));
                if (v.status() == Status.ENDED) {
                    c.ended = true;
                    c.finish();
                    return Mono.<Void>empty();
                }
                if (SESSION_STARTED.equals(step.event())) {
                    log.info("Survey {} started as room {} when PC {} joined", code, v.roomId(), c.userId);
                    return publish(code, SESSION_STARTED, ALL, v.roomId(), map(ROOM_ID, v.roomId()));
                }
                if (COORDINATOR_BACK.equals(step.event())) {
                    log.info("Coordinator {} back in {}", c.userId, code);
                    return publish(code, COORDINATOR_BACK, PARTICIPANTS, v.roomId(), map());
                }
                return Mono.<Void>empty();
            }));
        }
        return Mono.zip(store.view(code), store.connected(code)).flatMap(t -> {
            SessionView v = t.getT1();
            long n = t.getT2();
            statusCache.put(code, v.status());
            PushView p = v.running() ? v.current() : null;
            Mono<Boolean> answered = p == null ? Mono.just(false)
                    : store.hasAnswered(code, p.question().questionId(), c.userId);
            return Mono.zip(answered, snapshot(c, v)).flatMap(ar -> {
                boolean a = ar.getT1();
                c.send(state(c, v, n, a ? RECORDED : null, ar.getT2()));
                if (v.status() == Status.ENDED) {
                    c.ended = true;
                    c.finish();
                    return Mono.<Void>empty();
                }
                // in the lobby (WAITING) too: the PC's "Number of Users Joined"
                return publish(code, "PARTICIPANT_JOINED", COORDINATORS, v.roomId(),
                        map(USER_ID, c.userId, "name", c.name, "pod", pod, CONNECTED, n));
            });
        });
    }

    private record Step(SessionView view, String event) {
    }

    /**
     * What SESSION_STATE needs besides the survey view. results: of the current question once shown (else empty).
     * participants, texts: PC only (else empty): everyone who joined with whether they are connected, and the
     * free-text answers to the current question, which otherwise reach the PC only as live events. responders: PC's
     * controls only (not Stage View): who answered the current question, when and what, oldest first.
     */
    private record Snapshot(Map<String, Object> results, List<SessionView.Participant> participants,
            List<SessionView.TextAnswer> texts, List<SessionView.AskedQuestion> asked,
            List<Map<String, Object>> responders) {
    }

    private Mono<Snapshot> snapshot(Conn c, SessionView v) {
        PushView p = v.running() ? v.current() : null;
        Mono<Map<String, Object>> results = p != null && p.shown() ? shownResults(c.code, p) : Mono.just(Map.of());
        Mono<List<SessionView.Participant>> participants = c.coordinator ? store.participants(c.code)
                : Mono.just(List.of());
        // PC: the free-text answers so far; everyone once the PC revealed them
        Mono<List<SessionView.TextAnswer>> texts = p != null && (c.coordinator || p.revealed())
                && Responders.openEnded(p.question()) ? store.textAnswers(c.code, p.pushId()) : Mono.just(List.of());
        // PC only: the questions asked so far, so a refreshed deck shows their status and results
        Mono<List<SessionView.AskedQuestion>> asked = c.coordinator ? store.askedQuestions(c.code) : Mono.just(List.of());
        // PC's controls only: who answered the current question so far (its saved responses: name, time, answer)
        Mono<List<Map<String, Object>>> responders = c.coordinator && !c.stage && p != null
                ? store.responses(c.code, p.question().questionId()).map(r -> Responders.fromSaved(mapper, r))
                : Mono.just(List.of());
        return Mono.zip(results, participants, texts, asked, responders)
                .map(t -> new Snapshot(t.getT1(), t.getT2(), t.getT3(), t.getT4(), t.getT5()));
    }

    /**
     * SESSION_STATE: everything a (re)connecting socket needs to carry on from where the survey is now; the events
     * it missed are not replayed. For the current question: the results and (learners) the correct answer if the PC
     * showed / revealed them meanwhile, and (PC) the free-text answers so far. PC: also the list of learners who
     * joined, connected or not, and "questions": every question asked so far with its status and results
     * (SessionView.AskedQuestion), so a refreshed page shows them again. Learners get no history.
     */
    private byte[] state(Conn c, SessionView v, long connected, String myAnswer, Snapshot s) {
        RoomKeys.Ids ids = c.ids != null ? c.ids : v.ids();
        Map<String, Object> m = map(STATUS, v.status(),
                "role", c.coordinator ? "COORDINATOR" : "PARTICIPANT", "view", c.stage ? "STAGE" : "DECK");
        m.putAll(idFields(ids));
        Map<String, Object> current = currentPush(c, v, s);
        m.putAll(map("roomKey", c.code, ROOM_ID, v.roomId(), "pod", pod,
                CONNECTED, connected,
                "participants", c.coordinator ? s.participants() : null,
                "questions", c.coordinator ? s.asked() : null,
                "currentPush", current.isEmpty() ? null : current,
                "myAnswer", myAnswer == null ? null : map(STATUS, myAnswer),
                "resumeToken", c.resumeToken,
                "resumeExpiresIn", c.resumeToken == null ? null : c.resumeExpiresIn));
        return frames.event("SESSION_STATE", v.roomId(), m);
    }

    /** The run's four ids in SESSION_STATE (null when the socket has none). */
    private static Map<String, Object> idFields(RoomKeys.Ids ids) {
        if (ids == null) {
            return map("programId", null, "batchId", null, "sessionId", null, Constants.KEY_GROUP_ID, null);
        }
        return map("programId", ids.programId(), "batchId", ids.batchId(), "sessionId", ids.sessionId(),
                Constants.KEY_GROUP_ID, ids.groupId());
    }

    /**
     * SESSION_STATE's currentPush (empty without a current question: then left out): learners get the shown / revealed flags, the
     * results once shown and the correct answer once revealed; the PC the free-text answers and (controls only) who
     * answered so far.
     */
    private static Map<String, Object> currentPush(Conn c, SessionView v, Snapshot s) {
        PushView p = v.running() ? v.current() : null;
        if (p == null) {
            return Map.of();
        }
        Map<String, Object> current = c.coordinator ? p.forCoordinator() : p.forLearners();
        if (!c.coordinator) {
            current.put("resultsShown", p.shown());
            current.put("answerRevealed", p.revealed());
            if (p.revealed()) {
                current.putAll(revealed(p.question(), s.texts()));
            }
        }
        if (p.shown() && !s.results().isEmpty()) {
            current.put("results", s.results());
        }
        if (c.coordinator && "TEXT".equals(p.question().type())) {
            current.put("textAnswers", s.texts());
        }
        if (c.coordinator && !c.stage) {
            Responders.addTo(current, p.question(), s.responders());
        }
        return current;
    }

    /** The socket closed. A PC that drops (no LEAVE/END) pauses the survey when no other PC socket is left. */
    Mono<Void> onLeft(Conn c, String reason) {
        removeLocal(c);
        if (!c.joined) {
            return Mono.empty();
        }
        String code = c.code;
        bus.unsubscribe(code);
        boolean expected = c.explicitLeave || c.ended;
        // false: this pod was taken for dead and another pod already counted this socket out
        return presence.remove(c)
                .flatMap(owned -> owned ? left(code, c.connId, c.userId, c.name, c.coordinator, c.stage, reason,
                        expected) : Mono.<Void>empty());
    }

    /**
     * Counts one socket out of its survey, on its own pod or for a crashed pod. expected: LEAVE / END / survey over,
     * so nobody is told. PC: the survey pauses when it was the last PC socket. Learner: the PC is told, unless the
     * learner still has another socket (second tab, or already reconnected on another pod).
     */
    private Mono<Void> left(String code, String connId, String userId, String name, boolean coordinator,
            boolean stage, String reason, boolean expected) {
        if (stage) {
            // Stage View never counted as a PC: closing it neither pauses nor ends the room
            return Mono.empty();
        }
        if (coordinator) {
            return store.pcLeave(code, connId).flatMap(remaining -> {
                if (remaining > 0 || expected) {
                    return Mono.<Void>empty();
                }
                long now = System.currentTimeMillis();
                return store.pause(code, now).flatMap(v -> {
                    log.info("Coordinator {} lost in {}; survey paused", userId, code);
                    statusCache.put(code, Status.PAUSED);
                    schedulePcTimeout(code, now);
                    long waitSec = room.pcWaitTimeout().toSeconds();
                    return presence.paused(code, now).then(publish(code, "COORDINATOR_AWAY", PARTICIPANTS,
                            v.roomId(), map("waitSec", waitSec > 0 ? waitSec : null)));
                });
            });
        }
        return store.leave(code, userId).flatMap(l -> expected || l.stillConnected() ? Mono.<Void>empty()
                : store.view(code).filter(v -> v.status() != Status.ENDED).flatMap(v -> publish(code, "PARTICIPANT_LEFT",
                        COORDINATORS, v.roomId(), map("userId", userId, "name", name, "reason", reason,
                                CONNECTED, l.connected()))));
    }

    /** True when it was this pod's last socket of the survey. */
    private boolean removeLocal(Conn c) {
        boolean[] last = {false};
        local.computeIfPresent(c.code, (k, set) -> {
            set.remove(c);
            last[0] = set.isEmpty();
            return last[0] ? null : set;
        });
        if (last[0]) {
            pushCache.remove(c.code);
            statusCache.remove(c.code);
        }
        return last[0];
    }

    // ================================================================ inbound frames

    /** One frame from a socket. Frames of one socket are handled in order (the caller waits for this Mono). */
    Mono<Void> onFrame(Conn c, String text) {
        stats.framesIn.increment();
        JsonNode msg;
        try {
            msg = mapper.readTree(text);
        } catch (Exception e) {
            c.send(frames.error(null, "BAD_MESSAGE", "Not valid JSON"));
            return Mono.empty();
        }
        String event = msg.path("event").asText("");
        String requestId = msg.hasNonNull("requestId") ? msg.get("requestId").asText() : null;
        JsonNode data = msg.path("data");
        if (c.stage && !"PING".equals(event) && !"LEAVE".equals(event)) {
            return forbidden(c, event, requestId, "Stage View is read-only");
        }
        Mono<Void> work = switch (event) {
            // App-level heartbeat: real data both ways, so no proxy or load balancer on the way sees the socket as
            // idle (some ignore WebSocket ping/pong). The frame itself already counted as activity (idle check).
            case "PING" -> {
                c.send(frames.event("PONG", null, requestId == null ? null : map("requestId", requestId)));
                yield Mono.empty();
            }
            case "SUBMIT_ANSWER" -> c.coordinator ? forbidden(c, event, requestId, "Participants only")
                    : submit(c, requestId, data);
            case "LEAVE" -> leave(c, requestId);
            case "START_SESSION" -> pcOnly(c, event, requestId, () -> start(c, requestId));
            case "PUSH_QUESTION" -> pcOnly(c, event, requestId, () -> push(c, requestId, data));
            case "STOP_ANSWERS" -> pcOnly(c, event, requestId, () -> stop(c, requestId, data));
            case "RESUME_ANSWERS" -> pcOnly(c, event, requestId, () -> resumeAnswers(c, requestId, data));
            case "SHOW_RESULTS" -> pcOnly(c, event, requestId, () -> showResults(c, requestId, data));
            case "HIDE_RESULTS" -> pcOnly(c, event, requestId, () -> hideResults(c, requestId, data));
            case "REVEAL_ANSWER" -> pcOnly(c, event, requestId, () -> reveal(c, requestId, data));
            case "END_SESSION" -> pcOnly(c, event, requestId, () -> endByCoordinator(c, requestId));
            default -> {
                c.send(frames.error(requestId, "BAD_MESSAGE", "Unknown event '" + event + "'"));
                yield Mono.empty();
            }
        };
        return work.onErrorResume(RtsError.class, e -> {
            c.send(frames.fail(event, requestId, null, e.code, e.getMessage()));
            return Mono.empty();
        }).onErrorResume(e -> {
            log.warn("{} from {} in {} failed: {}", event, c.userId, c.code, e.toString());
            c.send(frames.fail(event, requestId, null, "TRY_AGAIN", "Temporary problem, please retry"));
            return Mono.empty();
        });
    }

    private Mono<Void> pcOnly(Conn c, String event, String requestId, java.util.function.Supplier<Mono<Void>> action) {
        return c.coordinator ? Mono.defer(action) : forbidden(c, event, requestId, "Coordinator only");
    }

    private Mono<Void> forbidden(Conn c, String event, String requestId, String message) {
        c.send(frames.fail(event, requestId, null, "FORBIDDEN", message));
        return Mono.empty();
    }

    // ================================================================ coordinator

    private Mono<Void> start(Conn c, String requestId) {
        return store.start(c.code, c.userId).flatMap(r -> {
            SessionView v = r.view();
            statusCache.put(c.code, v.status());
            c.send(frames.ok("START_SESSION", requestId, v.roomId(), map(ROOM_ID, v.roomId(), STATUS, v.status(),
                    "created", r.created())));
            if (!r.created()) {
                return Mono.empty();
            }
            log.info("Room {} started by {}", c.code, c.userId);
            return publish(c.code, SESSION_STARTED, ALL, v.roomId(), map(ROOM_ID, v.roomId()));
        });
    }

    private Mono<Void> push(Conn c, String requestId, JsonNode data) {
        JsonNode qn = data.path("question");
        String questionId = data.hasNonNull("questionId") ? data.get("questionId").asText()
                : qn.path("questionId").asText("");
        String invalid = questionId.isBlank() ? "questionId is required" : validateQuestion(qn);
        if (invalid != null) {
            return Mono.error(new RtsError("BAD_MESSAGE", invalid));
        }
        Question q0;
        try {
            q0 = mapper.treeToValue(qn, Question.class);
        } catch (Exception e) {
            return Mono.error(new RtsError("BAD_MESSAGE", "Malformed question"));
        }
        boolean choice = q0.choice();
        String mode = choice ? (q0.correctOptionIds() != null && !q0.correctOptionIds().isEmpty() ? "GRADED" : "POLL")
                : "POLL";
        Integer maxChars = choice ? null : Math.min(q0.maxChars() != null ? q0.maxChars()
                : "TEXT".equals(q0.type()) ? TEXT_MAX_CHARS : WORD_MAX_CHARS, room.maxTextChars());
        Question q = new Question(questionId, q0.type(), mode, q0.text(), choice ? q0.options() : null,
                choice && "GRADED".equals(mode) ? q0.correctOptionIds() : null, maxChars);
        int timerSec = data.path("timerSec").asInt(0);
        long now = System.currentTimeMillis();
        Long endsAt = timerSec > 0 ? now + timerSec * 1000L : null;
        return store.push(c.code, q, endsAt, now).flatMap(r -> {
            PushView p = r.push();
            stats.pushes.increment();
            c.send(frames.ok("PUSH_QUESTION", requestId, r.roomId(), map("pushId", p.pushId(),
                    "questionId", questionId, "pushSeq", r.pushSeq(), "endsAt", endsAt)));
            Mono<Void> closePrev = r.closedPushId() == null ? Mono.empty()
                    : publish(c.code, "ANSWERS_STOPPED", ALL, r.roomId(),
                            map("pushId", r.closedPushId(), "reason", "NEXT_QUESTION"));
            Event pushed = new Event(c.code, QUESTION_PUSHED, PARTICIPANTS, p.pushId(), false,
                    frames.event(QUESTION_PUSHED, r.roomId(), p.forLearners()));
            // the other coordinators' Decks (and this one: same pushId as the reply); not counted as deliveries
            Mono<Void> toDecks = Mono.defer(() -> publish(c.code, QUESTION_PUSHED, COORDINATORS, r.roomId(),
                    p.forCoordinator()));
            return closePrev.then(bus.publish(pushed)).then(toDecks).then(Mono.fromRunnable(() -> {
                timers.schedule(() -> deliveryReport(c, r.roomId(), p.pushId()),
                        room.deliveryReportDelay().toMillis(), TimeUnit.MILLISECONDS);
                if (r.closedQuestionId() != null) {
                    // the previous question's answers go to Kafka (after the reply; the PC isn't kept waiting)
                    closeAndSend(c.code, null, r.closedQuestionId(), "NEXT").subscribe(null,
                            e -> log.warn("Close of {} in {} failed: {}", r.closedQuestionId(), c.code, e.toString()));
                }
            }));
        });
    }

    /**
     * Closes a question (OPEN -> CLOSING: only the first close counts) and sends its answers to Kafka. pushId: the
     * request's push (STOP_ANSWERS), or null when the next question or the end closes it. True = closed here.
     */
    private Mono<Boolean> closeAndSend(String code, String pushId, String questionId, String closedReason) {
        return store.close(code, pushId, questionId).flatMap(closed -> !closed ? Mono.just(false)
                : events.questionClosed(code, questionId, closedReason, System.currentTimeMillis()).thenReturn(true));
    }

    private void deliveryReport(Conn pc, String roomId, String pushId) {
        if (!pc.isOpen()) {
            return;
        }
        store.delivery(pc.code, pushId).subscribe(d -> pc.send(frames.event("PUSH_DELIVERY", roomId,
                map("pushId", pushId, "delivered", d.delivered(),
                        "failed", d.failedUserIds().stream().map(u -> map("userId", u)).toList()))),
                e -> log.warn("Delivery report for {} {} failed: {}", pc.code, pushId, e.toString()));
    }

    /**
     * STOP_ANSWERS {pushId, reason}: reason BY_COORDINATOR (the PC pressed Stop, default) or TIMER (the PC's screen,
     * when its countdown reaches 0; the server runs no timer). The first STOP closes the question and sends its
     * answers to Kafka; a later one (another PC screen) gets OK with no effect.
     */
    private Mono<Void> stop(Conn c, String requestId, JsonNode data) {
        String pushId = data.path("pushId").asText("");
        String reason = "TIMER".equals(data.path("reason").asText("")) ? "TIMER" : "BY_COORDINATOR";
        return store.view(c.code).flatMap(v -> {
            PushView p = v.current();
            if (!v.running()) {
                return Mono.error(new RtsError("NOT_LIVE", "Session is not live"));
            }
            if (p == null || !p.pushId().equals(pushId)) {
                return Mono.error(new RtsError("NOT_CURRENT_QUESTION", "pushId is not the current question"));
            }
            String qid = p.question().questionId();
            return closeAndSend(c.code, pushId, qid, "TIMER".equals(reason) ? "TIMER" : "STOPPED")
                    .flatMap(closed -> store.answered(c.code, pushId).flatMap(n -> {
                        c.send(frames.ok("STOP_ANSWERS", requestId, v.roomId(), map("pushId", pushId, "answered", n)));
                        return closed ? publish(c.code, "ANSWERS_STOPPED", ALL, v.roomId(),
                                map("pushId", pushId, "reason", reason)) : Mono.<Void>empty();
                    }));
        });
    }

    /** RESUME_ANSWERS {pushId, timerSec?}: answers open again; closing again later re-sends the question's event. */
    private Mono<Void> resumeAnswers(Conn c, String requestId, JsonNode data) {
        String pushId = data.path("pushId").asText("");
        int timerSec = data.path("timerSec").asInt(0);
        Long endsAt = timerSec > 0 ? System.currentTimeMillis() + timerSec * 1000L : null;
        return store.view(c.code).flatMap(v -> {
            PushView cur = v.current();
            if (cur == null || !cur.pushId().equals(pushId)) {
                return Mono.error(notCurrent(v));
            }
            return store.reopen(c.code, pushId, cur.question().questionId(), endsAt)
                    .switchIfEmpty(Mono.error(() -> notCurrent(v)))
                    .flatMap(p -> {
                        c.send(frames.ok("RESUME_ANSWERS", requestId, v.roomId(), map("pushId", pushId,
                                "endsAt", endsAt)));
                        return publish(c.code, "ANSWERS_RESUMED", ALL, v.roomId(),
                                map("pushId", pushId, "endsAt", endsAt));
                    });
        });
    }

    private Mono<Void> showResults(Conn c, String requestId, JsonNode data) {
        String pushId = data.path("pushId").asText("");
        // one read of the room: it gives the current question (whose id MARK needs for the history) and the roomId
        return store.view(c.code).flatMap(v -> {
            PushView p = v.current();
            if (p == null || !p.pushId().equals(pushId)) {
                return Mono.error(notCurrent(v));
            }
            return store.mark(c.code, pushId, p.question().questionId(), "shown").flatMap(applied -> {
                if (!applied) {
                    // the PC pushed another question meanwhile
                    return Mono.error(notCurrent(v));
                }
                PushView shown = new PushView(p.pushId(), p.question(), p.open(), p.endsAt(), true, p.revealed());
                return shownResults(c.code, shown).flatMap(results -> {
                    c.send(frames.ok("SHOW_RESULTS", requestId, v.roomId(), map("pushId", pushId)));
                    return publish(c.code, "RESULTS_SHOWN", ALL, v.roomId(), results);
                });
            });
        });
    }

    /**
     * KB-16828: the PC switched "Show live results on learners' device" off. The current question's results are
     * marked not shown (also in its history) and everyone gets RESULTS_HIDDEN, so learners take them off the screen;
     * a socket that (re)connects gets resultsShown false and no results. SHOW_RESULTS shows them again.
     */
    private Mono<Void> hideResults(Conn c, String requestId, JsonNode data) {
        String pushId = data.path(PUSH_ID).asText("");
        return store.view(c.code).flatMap(v -> {
            PushView p = v.current();
            if (p == null || !p.pushId().equals(pushId)) {
                return Mono.error(notCurrent(v));
            }
            return store.mark(c.code, pushId, p.question().questionId(), "shown", false).flatMap(applied -> {
                if (!applied) {
                    // the PC pushed another question meanwhile
                    return Mono.error(notCurrent(v));
                }
                c.send(frames.ok("HIDE_RESULTS", requestId, v.roomId(), map(PUSH_ID, pushId)));
                return publish(c.code, "RESULTS_HIDDEN", ALL, v.roomId(), map(PUSH_ID, pushId));
            });
        });
    }

    /**
     * The results as shown to everyone (RESULTS_SHOWN, currentPush.results). An open-ended question the PC revealed
     * also carries its answers, without names, so they show whether the PC revealed before or after showing results.
     */
    private Mono<Map<String, Object>> shownResults(String code, PushView p) {
        Mono<Map<String, Object>> results = store.results(code, p);
        if (!p.revealed() || !Responders.openEnded(p.question())) {
            return results;
        }
        return results.zipWith(store.textAnswers(code, p.pushId()), Responders::withAnswers);
    }

    private Mono<Void> reveal(Conn c, String requestId, JsonNode data) {
        String pushId = data.path("pushId").asText("");
        return store.view(c.code).flatMap(v -> {
            if (!v.running()) {
                return Mono.error(new RtsError("NOT_LIVE", "Session is not live"));
            }
            if (v.current() == null || !v.current().pushId().equals(pushId)) {
                return Mono.error(new RtsError("NOT_CURRENT_QUESTION", "pushId is not the current question"));
            }
            Question q = v.current().question();
            boolean openEnded = Responders.openEnded(q);
            if (!q.graded() && !openEnded) {
                return Mono.error(new RtsError("NOT_GRADED", "This question has no correct answer"));
            }
            return store.mark(c.code, pushId, q.questionId(), "revealed").flatMap(applied -> {
                if (!applied) {
                    // the PC pushed another question meanwhile
                    return Mono.error(notCurrent(v));
                }
                c.send(frames.ok("REVEAL_ANSWER", requestId, v.roomId(), map("pushId", pushId)));
                Mono<List<SessionView.TextAnswer>> texts = openEnded ? store.textAnswers(c.code, pushId)
                        : Mono.just(List.of());
                return texts.flatMap(t -> {
                    Map<String, Object> revealed = map(PUSH_ID, pushId);
                    revealed.putAll(revealed(q, t));
                    Mono<Void> sent = publish(c.code, "ANSWER_REVEALED", ALL, v.roomId(), revealed);
                    if (!openEnded || !v.current().shown()) {
                        return sent;
                    }
                    // results already shown: they now carry the answers too
                    return sent.then(store.results(c.code, v.current()).flatMap(r ->
                            publish(c.code, "RESULTS_SHOWN", ALL, v.roomId(), Responders.withAnswers(r, t))));
                });
            });
        });
    }

    /**
     * What the PC revealed: the correct options of a graded question, or the answers of an open-ended one (oldest
     * first, text only: learners see what was said, not who said it).
     */
    private static Map<String, Object> revealed(Question q, List<SessionView.TextAnswer> texts) {
        return Responders.openEnded(q) ? map(Responders.ANSWERS, Responders.anonymous(texts))
                : map(CORRECT_OPTION_IDS, q.correctOptionIds());
    }

    /** NOT_LIVE if the room is not running, else NOT_CURRENT_QUESTION. */
    /** The error for a pushId that is not the current question, from a view already read. */
    private static RtsError notCurrent(SessionView v) {
        return v.running() ? new RtsError("NOT_CURRENT_QUESTION", "pushId is not the current question")
                : new RtsError("NOT_LIVE", "Session is not live");
    }

    private Mono<Void> endByCoordinator(Conn c, String requestId) {
        c.explicitLeave = true;
        return Mono.zip(store.view(c.code), store.connected(c.code)).flatMap(t -> {
            SessionView v = t.getT1();
            c.send(frames.ok("END_SESSION", requestId, v.roomId(), map(ROOM_ID, v.roomId(),
                    "pushed", v.pushCount(), "participants", t.getT2())));
            return end(c.code, "ENDED_BY_COORDINATOR", c.userId);
        });
    }

    private Mono<Void> leave(Conn c, String requestId) {
        c.explicitLeave = true;
        c.send(frames.ok("LEAVE", requestId, null, map()));
        Mono<Void> work = c.coordinator && !c.stage
                ? store.pcCount(c.code).flatMap(n -> n <= 1 ? end(c.code, "COORDINATOR_LEFT", null)
                        : Mono.<Void>empty())
                : Mono.empty();
        return work.then(Mono.fromRunnable(c::finish));
    }

    /**
     * WAITING/LIVE/PAUSED -> ENDED. The open question is closed first (its answers to Kafka, reason SESSION_END),
     * then RTS_SESSION_ENDED is queued after it; every pod sends SESSION_ENDED to its sockets of the room and closes
     * them. endedBy: the coordinator who pressed End, else null.
     */
    private Mono<Void> end(String code, String reason, String endedBy) {
        return store.view(code).flatMap(v -> {
            PushView p = v.current();
            Mono<Boolean> closeOpen = p == null ? Mono.just(false)
                    : closeAndSend(code, null, p.question().questionId(), "SESSION_END");
            return closeOpen.then(store.end(code)).flatMap(before -> {
                log.info("Room {} ended: {}", code, reason);
                statusCache.put(code, Status.ENDED);
                long endedOn = System.currentTimeMillis();
                Mono<Void> notify = bus.publish(new Event(code, "SESSION_ENDED", ALL, null, true,
                        frames.event("SESSION_ENDED", before.roomId(), map("reason", reason))))
                        .then(events.sessionEnded(code, before.ids(), reason, endedBy, endedOn));
                // the Cassandra record does not wait for, or depend on, the room events and Kafka (each runs to the
                // end; an error of either is reported after both); a joined count that can't be read counts as 0
                Mono<Void> record = store.joinedCount(code)
                        .onErrorResume(e -> {
                            log.warn("Room {} joined count not read: {}", code, e.toString());
                            return Mono.just(0L);
                        })
                        .defaultIfEmpty(0L)
                        .flatMap(n -> runEnds.ended(before.ids(), reason, endedBy, endedOn, n));
                return Mono.whenDelayError(notify, record);
            });
        });
    }

    // ================================================================ learner

    private Mono<Void> submit(Conn c, String requestId, JsonNode data) {
        String pushId = data.path("pushId").asText(null);
        if (pushId == null) {
            c.send(frames.submitResult(requestId, null, null, "INVALID_ANSWER", "pushId is required"));
            return Mono.empty();
        }
        return currentQuestion(c.code, pushId).flatMap(q -> {
            List<String> choice = new ArrayList<>();
            List<String> words = new ArrayList<>();
            if (!validAnswer(q, data, choice, words)) {
                return reply(c, requestId, pushId, "INVALID_ANSWER");
            }
            String text = "TEXT".equals(q.type()) ? data.path("text").asText().strip() : null;
            long now = System.currentTimeMillis();
            String response = response(q, choice, words, text, c.name, now);
            Submitted sub = new Submitted(pushId, q, choice, words, text, now);
            return store.submit(c.code, pushId, q.questionId(), c.userId, c.name, choice, words, text, response, now,
                    room.lateAnswerGrace().toMillis())
                    .flatMap(outcome -> submitted(c, requestId, sub, outcome));
        }).onErrorResume(RtsError.class, e -> reply(c, requestId, pushId, e.code));
    }

    /** A valid answer handed to the store: its push, question and content, and when it was given. */
    private record Submitted(String pushId, Question q, List<String> choice, List<String> words, String text,
            long now) {
    }

    /**
     * After the store's outcome: the reply to the learner; when RECORDED also the PC's "Who responded" panel
     * (ANSWER_RECEIVED: who, when and what; PC's controls only, never Stage View) and a free-text answer.
     */
    private Mono<Void> submitted(Conn c, String requestId, Submitted s, String outcome) {
        Mono<Void> r = reply(c, requestId, s.pushId(), outcome);
        if (!RECORDED.equals(outcome)) {
            return r;
        }
        r = r.then(publish(c.code, ANSWER_RECEIVED, COORDINATORS, null,
                Responders.received(s.pushId(), s.q(), c.userId, c.name, s.now(), s.choice(), s.words())));
        if ("TEXT".equals(s.q().type())) {
            return r.then(publish(c.code, "LIVE_TEXT_ANSWERS", COORDINATORS, null,
                    map(PUSH_ID, s.pushId(), "items", List.of(map("name", c.name, "text", s.text())))));
        }
        return r;
    }

    /** What the question's Kafka event carries for this learner: {answer, isCorrect, answeredOn, name}. */
    private String response(Question q, List<String> choice, List<String> words, String text, String name, long now) {
        Map<String, Object> answer = switch (q.type()) {
            case "SINGLE", "MULTI" -> map("choice", choice);
            case "TEXT" -> map("text", text);
            default -> map("words", words);
        };
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("name", name);
        r.put("answer", answer);
        r.put("isCorrect", q.choice() ? q.isCorrect(choice) : null);
        r.put("answeredOn", now);
        try {
            return mapper.writeValueAsString(r);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private Mono<Void> reply(Conn c, String requestId, String pushId, String outcome) {
        boolean recorded = RECORDED.equals(outcome);
        (recorded ? stats.answersRecorded : stats.answersNotRecorded).increment();
        c.send(frames.submitResult(requestId, null, pushId, recorded ? null : outcome, recorded ? null : outcome));
        return Mono.empty();
    }

    /** The question of pushId, from this pod's cache or the store; errors with the reason it cannot be answered. */
    private Mono<Question> currentQuestion(String code, String pushId) {
        CachedPush cached = pushCache.get(code);
        if (cached != null && cached.pushId().equals(pushId)) {
            return Mono.just(cached.question());
        }
        return store.view(code).flatMap(v -> {
            PushView p = v.current();
            if (p == null) {
                return Mono.error(new RtsError("NO_ACTIVE_QUESTION", "No question"));
            }
            pushCache.put(code, new CachedPush(p.pushId(), p.question()));
            return p.pushId().equals(pushId) ? Mono.just(p.question())
                    : Mono.error(new RtsError("NOT_CURRENT_QUESTION", "Not the current question"));
        });
    }

    /**
     * SINGLE: exactly one option id; MULTI: one or more distinct option ids; TEXT: not blank, at most maxChars;
     * WORD_CLOUD: 1-3 words of 1-maxChars characters, as typed (spaces tidied, {@link Words#tidy}).
     */
    static boolean validAnswer(Question q, JsonNode a, List<String> choice, List<String> words) {
        switch (q.type()) {
            case "SINGLE", "MULTI" -> {
                a.path("choice").forEach(n -> choice.add(n.isTextual() ? n.asText() : ""));
                List<String> ids = q.optionIds();
                return !choice.isEmpty() && !("SINGLE".equals(q.type()) && choice.size() != 1)
                        && new HashSet<>(choice).size() == choice.size() && ids.containsAll(choice);
            }
            case "TEXT" -> {
                String t = a.path("text").asText("").strip();
                int max = q.maxChars() == null ? TEXT_MAX_CHARS : q.maxChars();
                return !t.isEmpty() && t.length() <= max;
            }
            default -> {
                int max = q.maxChars() == null ? WORD_MAX_CHARS : q.maxChars();
                a.path("words").forEach(n -> words.add(Words.tidy(n.asText(""))));
                return !words.isEmpty() && words.size() <= MAX_WORDS
                        && words.stream().noneMatch(w -> w.isEmpty() || w.length() > max);
            }
        }
    }

    /**
     * The question as the deck API (#13) returns it: type and text; SINGLE / MULTI: 2-20 options {id, text, imageUrl}
     * with unique ids; GRADED: correctOptionIds from those ids, exactly one for SINGLE; POLL: none. TEXT: maxChars
     * 1-300; WORD_CLOUD: maxChars per word 1-20.
     */
    static String validateQuestion(JsonNode q) {
        String type = q.path("type").asText("");
        if (!TYPES.contains(type) || q.path("text").asText("").isBlank()) {
            return "Question type (SINGLE, MULTI, TEXT, WORD_CLOUD) and text are required";
        }
        JsonNode correct = q.path(CORRECT_OPTION_IDS);
        String mode = q.path("mode").asText("");
        if (type.equals("SINGLE") || type.equals("MULTI")) {
            JsonNode opts = q.path("options");
            int n = opts.size();
            if (!opts.isArray() || n < MIN_OPTIONS || n > MAX_OPTIONS) {
                return "Choice questions need " + MIN_OPTIONS + "-" + MAX_OPTIONS + " options";
            }
            Set<String> ids = new HashSet<>();
            for (JsonNode o : opts) {
                String id = o.path("id").asText("");
                if (!o.isObject() || id.isBlank() || !ids.add(id)
                        || (o.path("text").asText("").isBlank() && o.path("imageUrl").asText("").isBlank())) {
                    return "Each option needs a unique id and a text or image";
                }
            }
            boolean hasCorrect = correct.isArray() && correct.size() > 0;
            if ("POLL".equals(mode) && hasCorrect) {
                return "A POLL question has no correct options";
            }
            if ("GRADED".equals(mode) && !hasCorrect) {
                return "A GRADED question needs correctOptionIds";
            }
            if (hasCorrect) {
                for (JsonNode c : correct) {
                    if (!ids.contains(c.asText(""))) {
                        return "correctOptionIds must be ids of the options";
                    }
                }
                if (type.equals("SINGLE") && correct.size() != 1) {
                    return "Single choice has exactly one correct option";
                }
            }
            return null;
        }
        if ("GRADED".equals(mode) || (correct.isArray() && correct.size() > 0)) {
            return type + " questions are POLL only";
        }
        int max = type.equals("TEXT") ? TEXT_MAX_CHARS : WORD_MAX_CHARS;
        if (q.has("maxChars") && !q.get("maxChars").isNull()
                && (!q.get("maxChars").canConvertToInt() || q.get("maxChars").asInt() < 1
                        || q.get("maxChars").asInt() > max)) {
            return "maxChars must be 1-" + max;
        }
        return null;
    }

    // ================================================================ delivery to this pod's sockets

    private Mono<Void> publish(String code, String event, String target, String roomId, Object data) {
        return bus.publish(new Event(code, event, target, null, false, frames.event(event, roomId, data)));
    }

    /** An event of a survey this pod has sockets of: write it to the matching sockets. */
    private void deliver(Event e) {
        noteEvent(e);
        Set<Conn> set = local.get(e.code());
        if (set == null) {
            return;
        }
        long t0 = System.nanoTime();
        int ok = 0;
        List<String> failed = new ArrayList<>();
        List<Conn> matched = new ArrayList<>();
        int counted = 0;
        for (Conn c : set) {
            if (!(c.stage ? forStageView(e) : matches(e.target(), c))) {
                continue;
            }
            matched.add(c);
            boolean sent = c.send(e.frame());
            if (c.stage) {
                continue; // a question's deliveries count the learners only
            }
            counted++;
            if (sent) {
                ok++;
            } else {
                failed.add(c.userId);
            }
        }
        stats.fanout(System.nanoTime() - t0);
        if (e.closeAfter()) {
            matched.forEach(c -> {
                c.ended = true;
                c.finish();
            });
        }
        if (e.pushId() != null && counted > 0) {
            store.addDelivery(e.code(), e.pushId(), ok, failed)
                    .subscribe(null, err -> log.warn("Delivery count for {} failed: {}", e.code(), err.toString()));
        }
    }

    /**
     * Stage View (read-only, may be on a projector): what coordinators get, except who answered (ANSWER_RECEIVED) and
     * the coordinators' copy of a new question (it has the correct answer); of a new question it gets the learners'
     * copy instead.
     */
    static boolean forStageView(Event e) {
        return switch (e.event()) {
            case ANSWER_RECEIVED -> false;
            case QUESTION_PUSHED -> PARTICIPANTS.equals(e.target());
            default -> !PARTICIPANTS.equals(e.target());
        };
    }

    private static boolean matches(String target, Conn c) {
        return switch (target) {
            case PARTICIPANTS -> !c.coordinator;
            case COORDINATORS -> c.coordinator;
            default -> true;
        };
    }

    /** Keeps this pod's question cache and status (for /stats) in step with the survey's events. */
    private void noteEvent(Event e) {
        switch (e.event()) {
            case SESSION_STARTED, COORDINATOR_BACK -> statusCache.put(e.code(), Status.LIVE);
            case "COORDINATOR_AWAY" -> statusCache.put(e.code(), Status.PAUSED);
            case "SESSION_ENDED" -> statusCache.put(e.code(), Status.ENDED);
            // the learners' copy has no correct answer, so the first answer on this pod reads the question from Redis
            case QUESTION_PUSHED -> pushCache.remove(e.code());
            default -> { }
        }
    }

    // ================================================================ timers and loops

    /** PC lost: end the survey if it is still paused from the same drop when the wait runs out. */
    private void schedulePcTimeout(String code, long pausedAt) {
        long wait = room.pcWaitTimeout().toMillis();
        if (wait <= 0) {
            return;
        }
        timers.schedule(() -> store.view(code)
                .filter(v -> v.status() == Status.PAUSED && v.pausedAt() == pausedAt)
                .flatMap(v -> end(code, "COORDINATOR_TIMEOUT", null))
                .subscribe(null, e -> log.warn("PC timeout for {} failed: {}", code, e.toString())),
                wait, TimeUnit.MILLISECONDS);
    }

    /** LIVE_STATS (+ LIVE_RESULTS while answers are open) to each PC on this pod, only when the numbers change. */
    private void liveStatsTick() {
        for (Set<Conn> set : local.values()) {
            for (Conn pc : set) {
                if (!pc.coordinator || !pc.isOpen()) {
                    continue;
                }
                store.view(pc.code).filter(v -> v.status() == Status.LIVE && v.current() != null)
                        .flatMap(v -> {
                            PushView p = v.current();
                            return Mono.zip(store.connected(pc.code), store.answered(pc.code, p.pushId()),
                                    store.delivery(pc.code, p.pushId()), store.results(pc.code, p))
                                    .doOnNext(t -> {
                                        Map<String, Object> m = map(PUSH_ID, p.pushId(), CONNECTED, t.getT1(),
                                                "delivered", t.getT3().delivered(),
                                                "failed", t.getT3().failedUserIds().size(), "answered", t.getT2());
                                        String key = m.toString();
                                        if (!key.equals(pc.lastLiveStats)) {
                                            pc.lastLiveStats = key;
                                            pc.send(frames.event("LIVE_STATS", v.roomId(), m));
                                            if (p.open()) {
                                                pc.send(frames.event("LIVE_RESULTS", v.roomId(), t.getT4()));
                                            }
                                        }
                                    });
                        })
                        .subscribe(null, e -> log.debug("Live stats for {} failed: {}", pc.code, e.toString()));
            }
        }
    }

    /** Ping every socket on this pod; close the ones silent for longer than idle-timeout. */
    private void pingSweep() {
        long cutoff = System.currentTimeMillis() - ws.idleTimeout().toMillis();
        for (Set<Conn> set : local.values()) {
            for (Conn c : set) {
                if (c.lastSeen < cutoff) {
                    stats.idleClosed.increment();
                    c.close(Conn.CONNECTION_LOST);
                } else {
                    c.ping();
                }
            }
        }
    }

    /**
     * Every heartbeat: tell Redis this pod is alive; count out the sockets of pods that stopped heartbeating (they
     * crashed: nobody ran their leave); end paused surveys whose PC wait ran out (the pod holding that timer may be
     * gone); re-send room events Kafka has not acknowledged. Each piece of work is claimed in Redis, so with several
     * pods sweeping it is done once.
     */
    private void presenceSweep() {
        long now = System.currentTimeMillis();
        presence.heartbeat().flatMap(reaped -> {
            if (reaped) {
                // this pod stalled long enough to be taken for dead; its sockets were counted out, so drop them
                // and let the clients reconnect and be counted again
                log.warn("This pod was taken for dead (no heartbeat for {}); closing its sockets",
                        podSettings.deadAfter());
                closeAll();
            }
            return presence.claimDeadPods(now - podSettings.deadAfter().toMillis())
                    .concatMap(o -> left(o.code(), o.connId(), o.userId(), o.name(), o.coordinator(), o.stage(),
                            "CONNECTION_LOST", false)
                            .onErrorResume(e -> {
                                log.warn("Clean-up of {} in {} failed: {}", o.userId(), o.code(), e.toString());
                                return Mono.empty();
                            }))
                    .then();
        }).then(Mono.defer(() -> {
            long wait = room.pcWaitTimeout().toMillis();
            if (wait <= 0) {
                return Mono.<Void>empty();
            }
            return presence.takePausedBefore(now - wait)
                    .concatMap(t -> store.view(t.getT1())
                            .filter(v -> v.status() == Status.PAUSED && v.pausedAt() == t.getT2())
                            .flatMap(v -> end(t.getT1(), "COORDINATOR_TIMEOUT", null)))
                    .then();
        }))
                // room events Kafka has not acknowledged yet (any pod's): sent again, in order
                .then(Mono.defer(events::retry).onErrorResume(e -> Mono.empty()))
                .subscribe(null, e -> log.warn("Presence sweep failed: {}", e.toString()));
    }

    /** Surveys with sockets on this pod, by last known status (for /stats). */
    Map<String, Object> summary() {
        Map<String, Integer> by = new LinkedHashMap<>();
        int maxSize = 0;
        for (Map.Entry<String, Set<Conn>> e : local.entrySet()) {
            by.merge(statusCache.getOrDefault(e.getKey(), Status.WAITING).name().toLowerCase(), 1, Integer::sum);
            maxSize = Math.max(maxSize, e.getValue().size());
        }
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("total", local.size());
        for (Status st : Status.values()) {
            m.put(st.name().toLowerCase(), by.getOrDefault(st.name().toLowerCase(), 0));
        }
        m.put("largestSockets", maxSize);
        return m;
    }
}
