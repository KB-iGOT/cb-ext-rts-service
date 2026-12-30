package com.igot.cb.websocket.store;

import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.RtsSettings;
import com.igot.cb.redis.LuaScripts;
import com.igot.cb.redis.RedisKeys;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.store.SessionView.Delivery;
import com.igot.cb.websocket.store.SessionView.Participant;
import com.igot.cb.websocket.store.SessionView.PushResult;
import com.igot.cb.websocket.store.SessionView.PushView;
import com.igot.cb.websocket.store.SessionView.Question;
import com.igot.cb.websocket.store.SessionView.StartResult;
import com.igot.cb.websocket.store.SessionView.Status;
import com.igot.cb.websocket.store.SessionView.TextAnswer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * Live room state in Redis, shared by all pods (LLD §4). Keys carry the hash tag {rk} = roomKey so one room stays on
 * one Redis Cluster slot:
 * <pre>
 * rts:{rk}:room                 hash  status roomId coordinatorId pausedAt pushCount pushId qid q open endsAt shown
 *                                     revealed programId batchId sessionId groupId
 * rts:{rk}:people               hash  learner userId -> "{open sockets}|{name}" for everyone who joined (kept at 0
 *                                     after leaving: lobby list, joinedCount), and ~connected = learners with a socket
 *                                     open now (the 200 cap; two tabs = one learner)
 * rts:{rk}:pcs                  set   PC (DECK) socket ids: pause only when the last one is gone; not Stage View
 * rts:{rk}:questions            hash  {qid}:{attr} for every question pushed in the room: state (OPEN | CLOSING |
 *                                     CLOSED: only one pod sends the close event), type, mode, pushSeq, pushedOn, and
 *                                     of its latest push: pushId, q (question JSON), shown, revealed (the PC's
 *                                     question history after a refresh)
 * rts:{rk}:q:{qid}:resp         hash  userId -> {answer, isCorrect, answeredOn, name}: who answered this question
 *                                     (one answer per question, any push; HSETNX) and the question's Kafka event
 * rts:{rk}:{pushId}:cnt         hash  total, c:{optionId} (answers); dlv (sockets written to, summed over pods),
 *                                     f:{userId} (learners it could not be written to)
 * rts:{rk}:{pushId}:words       zset  word -> count
 * rts:{rk}:{pushId}:texts       list  open-ended answers {userId, name, text}, oldest first
 * </pre>
 * Every check-then-change is one Lua script, so pods never overwrite each other. The server runs no question timer:
 * SUBMIT refuses answers later than endsAt + grace, and the PC's screen closes the question at 0.
 */
@Component
public class RedisSessionStore implements SessionStore {

    private static final RedisScript<String> REMEMBER_IDS = LuaScripts.load("remember-ids", String.class);

    private static final RedisScript<String> START = LuaScripts.load("start", String.class);

    private static final RedisScript<String> TRANSITION = LuaScripts.load("transition", String.class);

    /** From WAITING (the lobby), LIVE or PAUSED. */
    private static final RedisScript<String> END = LuaScripts.load("end", String.class);

    /**
     * KEYS: room, questions. ARGV: question JSON, endsAt, questionId, now, ttl, type, mode. Returns
     * pushId|closedPushId|closedQuestionId|pushSeq.
     */
    private static final RedisScript<String> PUSH = LuaScripts.load("push", String.class);

    /** KEYS: room, questions. ARGV: pushId ('' = any), questionId. */
    private static final RedisScript<String> CLOSE = LuaScripts.load("close", String.class);

    /** KEYS: questions. ARGV: questionId. */
    private static final RedisScript<String> MARK_CLOSED = LuaScripts.load("mark-closed", String.class);

    /** KEYS: room, questions. ARGV: pushId, endsAt, ttl, questionId. */
    private static final RedisScript<String> REOPEN = LuaScripts.load("reopen", String.class);

    /**
     * KEYS: room, questions (also marked there, for the question history). ARGV: pushId, field, questionId, value ("0"
     * clears it: HIDE_RESULTS; anything else, or none, sets it).
     */
    private static final RedisScript<String> MARK = LuaScripts.load("mark", String.class);

    /**
     * KEYS: room, q:resp, cnt, words, texts. ARGV: pushId, userId, now, graceMs, response, option ids
     * (0x1F separated), words (0x1F separated), text JSON, ttl.
     */
    private static final RedisScript<String> SUBMIT = LuaScripts.load("submit", String.class);

    /**
     * Learner socket joins (KEYS: people; ARGV: userId, max, ttl, name): connected learners capped atomically; a
     * second tab of the same learner is not new. Returns the connected count, or -1 when the room is full.
     */
    private static final RedisScript<Long> JOIN = LuaScripts.load("join", Long.class);

    /**
     * KEYS: people; ARGV: userId. Returns "connected,still": still = 1 when the learner has another socket open (other
     * tab, other pod). The learner stays listed with 0 sockets (lobby list, joinedCount).
     */
    private static final RedisScript<String> LEAVE = LuaScripts.load("leave", String.class);

    static final String SEPARATOR = "\u001f";
    /** people field: learners with a socket open now (every other field is a learner). */
    static final String CONNECTED = "~connected";
    /** cnt fields for delivery; answer counts are total and c:{optionId}, so they never clash. */
    static final String DELIVERED = "dlv";
    static final String FAILED_PREFIX = "f:";

    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final Duration ttl;
    private final Duration ttlAfterEnd;
    /**
     * Work after a Redis reply continues here, not on the Redis client's I/O thread: that one thread carries all
     * of this pod's Redis traffic, and building frames / writing sockets on it delays every other reply.
     */
    private final Scheduler worker = Schedulers.parallel();

    public RedisSessionStore(ReactiveStringRedisTemplate redis, ObjectMapper mapper, RtsSettings settings) {
        this.redis = redis;
        this.mapper = mapper;
        this.ttl = settings.room().ttl();
        this.ttlAfterEnd = settings.room().ttlAfterEnd();
    }







    private <T> Mono<T> run(RedisScript<T> script, List<String> keys, Object... args) {
        List<String> argv = new ArrayList<>(args.length);
        for (Object a : args) {
            argv.add(a == null ? "" : a.toString());
        }
        return off(redis.execute(script, keys, argv).next());
    }

    private <T> Mono<T> off(Mono<T> m) {
        return m.publishOn(worker);
    }

    // ---------------------------------------------------------------- read

    @Override
    public Mono<SessionView> view(String code) {
        return off(redis.<String, String>opsForHash().entries(RedisKeys.room(code))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue))
                .map(h -> toView(code, h));
    }

    private SessionView toView(String code, Map<String, String> h) {
        RoomKeys.Ids ids = h.get("programId") == null ? null
                : new RoomKeys.Ids(h.get("programId"), h.get("batchId"), h.get("sessionId"), h.get("groupId"));
        if (h.get("status") == null) {
            return SessionView.waiting(code, ids);
        }
        PushView push = null;
        if (h.get("pushId") != null && h.get("q") != null) {
            push = new PushView(h.get("pushId"), readQuestion(h.get("q")), "1".equals(h.get("open")),
                    parseLong(h.get("endsAt")), "1".equals(h.get("shown")), "1".equals(h.get("revealed")));
        }
        return new SessionView(code, h.getOrDefault("roomId", code), Status.valueOf(h.get("status")),
                h.get("coordinatorId"), Long.parseLong(h.getOrDefault("pausedAt", "0")),
                Integer.parseInt(h.getOrDefault("pushCount", "0")), push, ids);
    }

    private static Long parseLong(String s) {
        return s == null || s.isEmpty() ? null : Long.valueOf(s);
    }

    private Question readQuestion(String json) {
        try {
            return mapper.readValue(json, Question.class);
        } catch (Exception e) {
            throw new IllegalStateException("Corrupt question snapshot", e);
        }
    }

    private String writeQuestion(Question q) {
        try {
            return mapper.writeValueAsString(q);
        } catch (Exception e) {
            throw new IllegalArgumentException("Question not serialisable", e);
        }
    }

    @Override
    public Mono<Void> rememberIds(String code, RoomKeys.Ids ids) {
        if (ids == null || !ids.complete()) {
            return Mono.empty();
        }
        return run(REMEMBER_IDS, List.of(RedisKeys.room(code)), ids.programId(), ids.batchId(), ids.sessionId(),
                ids.groupId(), ttl.toMillis()).then();
    }

    // ---------------------------------------------------------------- lifecycle

    @Override
    public Mono<StartResult> start(String code, String coordinatorId) {
        return run(START, List.of(RedisKeys.room(code)), code, coordinatorId, ttl.toMillis()).flatMap(r -> "ENDED".equals(r)
                ? Mono.error(new RtsError("NOT_LIVE", "This live session has ended; use Run again for a new run"))
                : view(code).map(v -> new StartResult(v, "1".equals(r))));
    }

    @Override
    public Mono<SessionView> pause(String code, long now) {
        return run(TRANSITION, List.of(RedisKeys.room(code)), "LIVE", "PAUSED", now).filter("1"::equals).flatMap(ok -> view(code));
    }

    @Override
    public Mono<SessionView> resume(String code) {
        return run(TRANSITION, List.of(RedisKeys.room(code)), "PAUSED", "LIVE", 0).filter("1"::equals).flatMap(ok -> view(code));
    }

    @Override
    public Mono<SessionView> end(String code) {
        return view(code).flatMap(before -> run(END, List.of(RedisKeys.room(code)), ttlAfterEnd.toMillis())
                .filter("1"::equals)
                .flatMap(ok -> expireAfterEnd(code, before.pushCount()).thenReturn(before)));
    }

    /**
     * Every live key of the room goes 1 h after the end (rts.room.ttl-after-end), not 12 h after its last write. The
     * room key itself is set by the END script. Kept for the full rts.room.ttl: the questions hash and each
     * question's responses, which the outbox still needs if Kafka was down when the room ended.
     */
    private Mono<Void> expireAfterEnd(String code, int pushCount) {
        List<String> keys = new ArrayList<>(List.of(RedisKeys.people(code), RedisKeys.pcs(code)));
        for (int i = 1; i <= pushCount; i++) {
            keys.addAll(RedisKeys.pushKeys(code, "P-" + i));
        }
        return off(Flux.fromIterable(keys).flatMap(k -> redis.expire(k, ttlAfterEnd)).then());
    }

    // ---------------------------------------------------------------- questions

    @Override
    public Mono<PushResult> push(String code, Question q, Long endsAt, long now) {
        String qid = q.questionId();
        return run(PUSH, List.of(RedisKeys.room(code), RedisKeys.questions(code)),
                writeQuestion(q), endsAt, qid, now, ttl.toMillis(), q.type(), q.mode()).flatMap(r -> {
                    if ("NOT_LIVE".equals(r)) {
                        return Mono.error(new RtsError("NOT_LIVE", "Session is not live"));
                    }
                    String[] p = r.split("\\|", -1);
                    return Mono.just(new PushResult(code, new PushView(p[0], q, true, endsAt, false, false),
                            p[1].isEmpty() ? null : p[1], p[2].isEmpty() ? null : p[2], Integer.parseInt(p[3])));
                });
    }

    @Override
    public Mono<Boolean> close(String code, String pushId, String questionId) {
        return run(CLOSE, List.of(RedisKeys.room(code), RedisKeys.questions(code)), pushId, questionId).flatMap(r ->
                "NOT_CURRENT".equals(r) ? Mono.error(new RtsError("NOT_CURRENT_QUESTION",
                        "pushId is not the current question")) : Mono.just("1".equals(r)));
    }

    @Override
    public Mono<Void> markClosed(String code, String questionId) {
        return run(MARK_CLOSED, List.of(RedisKeys.questions(code)), questionId).then();
    }

    @Override
    public Mono<PushView> reopen(String code, String pushId, String questionId, Long endsAt) {
        return run(REOPEN, List.of(RedisKeys.room(code), RedisKeys.questions(code)), pushId, endsAt, ttl.toMillis(), questionId)
                .filter("1"::equals).flatMap(ok -> view(code)).mapNotNull(SessionView::current);
    }

    @Override
    public Mono<Boolean> mark(String code, String pushId, String questionId, String field) {
        return mark(code, pushId, questionId, field, true);
    }

    @Override
    public Mono<Boolean> mark(String code, String pushId, String questionId, String field, boolean on) {
        return run(MARK, List.of(RedisKeys.room(code), RedisKeys.questions(code)), pushId, field, questionId,
                on ? "1" : "0").map("1"::equals).defaultIfEmpty(false);
    }

    @Override
    public Mono<String> submit(String code, String pushId, String questionId, String userId, String name,
            List<String> choice, List<String> words, String text, String response, long now, long graceMs) {
        String choices = choice == null ? "" : String.join(SEPARATOR, choice);
        String w = words == null ? "" : Words.forCount(words, SEPARATOR);
        String t;
        try {
            t = text == null ? "" : mapper.writeValueAsString(new TextAnswer(userId, name, text));
        } catch (Exception e) {
            return Mono.error(e);
        }
        return run(SUBMIT, List.of(RedisKeys.room(code), RedisKeys.responses(code, questionId),
                RedisKeys.pushCounts(code, pushId), RedisKeys.pushWords(code, pushId), RedisKeys.pushTexts(code, pushId)),
                pushId, userId, now, graceMs, response, choices, w, t, ttl.toMillis());
    }

    @Override
    public Mono<List<TextAnswer>> textAnswers(String code, String pushId) {
        return off(redis.opsForList().range(RedisKeys.pushTexts(code, pushId), 0, -1).map(json -> {
            try {
                return mapper.readValue(json, TextAnswer.class);
            } catch (Exception e) {
                throw new IllegalStateException("Bad text answer", e);
            }
        }).collectList());
    }

    @Override
    public Mono<Boolean> hasAnswered(String code, String questionId, String userId) {
        return off(redis.opsForHash().hasKey(RedisKeys.responses(code, questionId), userId));
    }

    @Override
    public Mono<Long> answered(String code, String pushId) {
        return off(redis.<String, String>opsForHash().get(RedisKeys.pushCounts(code, pushId), "total")
                .map(Long::valueOf).defaultIfEmpty(0L));
    }

    @Override
    public Mono<Map<String, Object>> results(String code, PushView push) {
        String pushId = push.pushId();
        Question q = push.question();
        Mono<Map<String, String>> counts = off(redis.<String, String>opsForHash().entries(RedisKeys.pushCounts(code, pushId))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue));
        if (q.choice()) {
            return counts.map(h -> {
                Map<String, Long> c = new LinkedHashMap<>();
                for (String id : q.optionIds()) {
                    c.put(id, Long.parseLong(h.getOrDefault("c:" + id, "0")));
                }
                return Results.choice(pushId, Long.parseLong(h.getOrDefault("total", "0")), c);
            });
        }
        if ("WORD_CLOUD".equals(q.type())) {
            return counts.zipWith(redis.opsForZSet()
                    .reverseRangeWithScores(RedisKeys.pushWords(code, pushId), Range.closed(0L, (long) Results.TOP_WORDS - 1))
                    .map(t -> List.<Object>of(t.getValue(), t.getScore().longValue()))
                    .collectList().publishOn(worker))
                    .map(t -> Results.words(pushId, Long.parseLong(t.getT1().getOrDefault("total", "0")),
                            Words.shown(t.getT2(), t.getT1())));
        }
        return counts.map(h -> Results.text(pushId, Long.parseLong(h.getOrDefault("total", "0"))));
    }

    @Override
    public Mono<Map<String, String>> responses(String code, String questionId) {
        return off(redis.<String, String>opsForHash().entries(RedisKeys.responses(code, questionId))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /** A question's attributes in the questions hash: {qid}:{attr}. */
    static final List<String> QUESTION_ATTRS = List.of("state", "type", "mode", "pushSeq", "pushedOn", "pushId", "q",
            "shown", "revealed");

    @Override
    public Mono<Map<String, String>> questionMeta(String code, String questionId) {
        List<Object> fields = QUESTION_ATTRS.stream().<Object>map(a -> questionId + ":" + a).toList();
        return off(redis.<Object, String>opsForHash().multiGet(RedisKeys.questions(code), fields)).map(values -> {
            Map<String, String> m = new LinkedHashMap<>();
            for (int i = 0; i < QUESTION_ATTRS.size(); i++) {
                if (values.get(i) != null) {
                    m.put(QUESTION_ATTRS.get(i), values.get(i));
                }
            }
            return m;
        });
    }

    @Override
    public Mono<List<SessionView.AskedQuestion>> askedQuestions(String code) {
        return off(redis.<String, String>opsForHash().entries(RedisKeys.questions(code))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue))
                .flatMapMany(h -> Flux.fromIterable(byQuestion(h).entrySet()))
                .flatMap(e -> askedQuestion(code, e.getKey(), e.getValue()), 8)
                .collectSortedList(Comparator.comparing(SessionView.AskedQuestion::pushedOn,
                        Comparator.nullsLast(Comparator.naturalOrder())));
    }

    /** The questions hash split per question: qid -> {attr -> value}. */
    static Map<String, Map<String, String>> byQuestion(Map<String, String> h) {
        Map<String, Map<String, String>> out = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : h.entrySet()) {
            int i = e.getKey().lastIndexOf(':');
            if (i > 0 && QUESTION_ATTRS.contains(e.getKey().substring(i + 1))) {
                out.computeIfAbsent(e.getKey().substring(0, i), k -> new LinkedHashMap<>())
                        .put(e.getKey().substring(i + 1), e.getValue());
            }
        }
        return out;
    }

    /** One question of the room's history: its attributes, who answered, and the results of its latest push. */
    private Mono<SessionView.AskedQuestion> askedQuestion(String code, String qid, Map<String, String> m) {
        Mono<Long> answered = off(redis.opsForHash().size(RedisKeys.responses(code, qid))).defaultIfEmpty(0L);
        return answered.flatMap(n -> {
            String pushId = m.get("pushId");
            boolean shown = "1".equals(m.get("shown"));
            boolean revealed = "1".equals(m.get("revealed"));
            Question q = pushId == null || m.get("q") == null ? null : readQuestion(m.get("q"));
            Mono<Map<String, Object>> results = q == null ? Mono.just(Map.of())
                    : results(code, new PushView(pushId, q, false, null, shown, revealed));
            String status = "OPEN".equals(m.get("state")) ? "OPEN" : "CLOSED";
            return results.map(r -> new SessionView.AskedQuestion(qid, m.get("type"), m.get("mode"), status,
                    (int) parseLong(m.getOrDefault("pushSeq", "0")).longValue(), parseLong(m.get("pushedOn")), pushId,
                    n, shown, revealed, r.isEmpty() ? null : r));
        });
    }

    // ---------------------------------------------------------------- who is connected

    @Override
    public Mono<Long> join(String code, String userId, String name, int max) {
        return run(JOIN, List.of(RedisKeys.people(code)), userId, max, ttl.toMillis(), name);
    }

    @Override
    public Mono<List<Participant>> participants(String code) {
        return off(redis.<String, String>opsForHash().entries(RedisKeys.people(code))
                .filter(e -> !CONNECTED.equals(e.getKey()))
                .map(e -> {
                    String v = e.getValue();
                    int bar = v.indexOf('|');
                    boolean online = bar > 0 && !"0".equals(v.substring(0, bar));
                    return new Participant(e.getKey(), bar < 0 ? v : v.substring(bar + 1), online);
                })
                .collectList())
                .map(list -> list.stream()
                        .sorted(Comparator.comparing(Participant::name, String.CASE_INSENSITIVE_ORDER)).toList());
    }

    @Override
    public Mono<Long> joinedCount(String code) {
        // every field but ~connected is a learner who joined; ~connected exists once anyone has joined
        return off(redis.opsForHash().size(RedisKeys.people(code))).map(n -> Math.max(0L, n - 1));
    }

    @Override
    public Mono<SessionView.Left> leave(String code, String userId) {
        return run(LEAVE, List.of(RedisKeys.people(code)), userId).map(r -> {
            String[] p = r.split(",");
            return new SessionView.Left(Long.parseLong(p[0]), "1".equals(p[1]));
        });
    }

    @Override
    public Mono<Long> connected(String code) {
        return off(redis.<String, String>opsForHash().get(RedisKeys.people(code), CONNECTED).map(Long::valueOf)
                .defaultIfEmpty(0L));
    }

    @Override
    public Mono<Long> pcJoin(String code, String connId) {
        return off(redis.opsForSet().add(RedisKeys.pcs(code), connId).then(redis.expire(RedisKeys.pcs(code), ttl))
                .then(redis.opsForSet().size(RedisKeys.pcs(code))));
    }

    @Override
    public Mono<Long> pcLeave(String code, String connId) {
        return off(redis.opsForSet().remove(RedisKeys.pcs(code), connId).then(redis.opsForSet().size(RedisKeys.pcs(code))));
    }

    @Override
    public Mono<Long> pcCount(String code) {
        return off(redis.opsForSet().size(RedisKeys.pcs(code)));
    }

    // ---------------------------------------------------------------- delivery

    /** Delivery is kept in the push's cnt hash: dlv = sockets written to, f:{userId} = learners it failed for. */
    @Override
    public Mono<Void> addDelivery(String code, String pushId, long delivered, Collection<String> failed) {
        String cnt = RedisKeys.pushCounts(code, pushId);
        Mono<?> write = redis.opsForHash().increment(cnt, DELIVERED, delivered);
        if (!failed.isEmpty()) {
            Map<String, String> f = new LinkedHashMap<>();
            for (String userId : failed) {
                f.put(FAILED_PREFIX + userId, "1");
            }
            write = write.then(redis.opsForHash().putAll(cnt, f));
        }
        return off(write.then(redis.expire(cnt, ttl)).then());
    }

    @Override
    public Mono<Delivery> delivery(String code, String pushId) {
        return off(redis.<String, String>opsForHash().entries(RedisKeys.pushCounts(code, pushId))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue))
                .map(h -> new Delivery(Long.parseLong(h.getOrDefault(DELIVERED, "0")), h.keySet().stream()
                        .filter(k -> k.startsWith(FAILED_PREFIX)).map(k -> k.substring(FAILED_PREFIX.length()))
                        .limit(500).toList()));
    }
}
