package com.igot.cb.websocket.store;

import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.RtsSettings;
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
 * rts:{rk}:conn                 hash  learner userId -> open sockets (the 200 cap counts fields; two tabs = one)
 * rts:{rk}:names                hash  learner userId -> name, everyone who joined (lobby list, joinedCount)
 * rts:{rk}:pcs                  set   PC (DECK) socket ids: pause only when the last one is gone; not Stage View
 * rts:{rk}:qids                 set   questionIds pushed in the room
 * rts:{rk}:q:{qid}:ans          set   learners who answered this question (one answer per question, any push)
 * rts:{rk}:q:{qid}:resp         hash  userId -> {answer, isCorrect, answeredOn, name}: the question's Kafka event
 * rts:{rk}:q:{qid}:state        str   OPEN | CLOSING | CLOSED: only one pod sends the close event
 * rts:{rk}:q:{qid}:meta         hash  type mode pushSeq pushedOn, and of its latest push: pushId q (question JSON)
 *                                     shown revealed (the PC's question history after a refresh)
 * rts:{rk}:{pushId}:cnt         hash  total, c:{optionId}
 * rts:{rk}:{pushId}:words       zset  word -> count
 * rts:{rk}:{pushId}:texts       list  open-ended answers {userId, name, text}, oldest first
 * rts:{rk}:{pushId}:dlv / dlvf  hash / set  delivered (summed over pods) / learners it could not be written to
 * </pre>
 * Every check-then-change is one Lua script, so pods never overwrite each other. The server runs no question timer:
 * SUBMIT refuses answers later than endsAt + grace, and the PC's screen closes the question at 0.
 */
@Component
public class RedisSessionStore implements SessionStore {

    private static final RedisScript<String> REMEMBER_IDS = RedisScript.of("""
            if redis.call('HEXISTS', KEYS[1], 'programId') == 0 then
              redis.call('HSET', KEYS[1], 'programId', ARGV[1], 'batchId', ARGV[2], 'sessionId', ARGV[3],
                'groupId', ARGV[4])
            end
            if redis.call('PTTL', KEYS[1]) < 0 then redis.call('PEXPIRE', KEYS[1], ARGV[5]) end
            return '1'
            """, String.class);

    private static final RedisScript<String> START = RedisScript.of("""
            local s = redis.call('HGET', KEYS[1], 'status')
            if s == 'LIVE' or s == 'PAUSED' then return '0' end
            if s == 'ENDED' then return 'ENDED' end
            redis.call('HDEL', KEYS[1], 'pushId', 'qid', 'q', 'open', 'endsAt', 'shown', 'revealed')
            redis.call('HSET', KEYS[1], 'roomId', ARGV[1], 'status', 'LIVE', 'coordinatorId', ARGV[2],
                'pausedAt', '0', 'pushCount', '0')
            redis.call('PEXPIRE', KEYS[1], ARGV[3])
            return '1'
            """, String.class);

    private static final RedisScript<String> TRANSITION = RedisScript.of("""
            if redis.call('HGET', KEYS[1], 'status') ~= ARGV[1] then return '0' end
            redis.call('HSET', KEYS[1], 'status', ARGV[2], 'pausedAt', ARGV[3])
            return '1'
            """, String.class);

    /** From WAITING (the lobby), LIVE or PAUSED. */
    private static final RedisScript<String> END = RedisScript.of("""
            if redis.call('HGET', KEYS[1], 'status') == 'ENDED' then return '0' end
            redis.call('HSET', KEYS[1], 'status', 'ENDED', 'open', '0')
            redis.call('PEXPIRE', KEYS[1], ARGV[1])
            return '1'
            """, String.class);

    /** KEYS: room, qids, q:meta, q:state. Returns pushId|closedPushId|closedQuestionId|pushSeq. */
    private static final RedisScript<String> PUSH = RedisScript.of("""
            if redis.call('HGET', KEYS[1], 'status') ~= 'LIVE' then return 'NOT_LIVE' end
            local prev = redis.call('HGET', KEYS[1], 'pushId')
            local prevOpen = redis.call('HGET', KEYS[1], 'open')
            local prevQ = redis.call('HGET', KEYS[1], 'qid')
            local n = redis.call('HINCRBY', KEYS[1], 'pushCount', 1)
            local pid = 'P-' .. n
            redis.call('HSET', KEYS[1], 'pushId', pid, 'qid', ARGV[3], 'q', ARGV[1], 'open', '1', 'endsAt', ARGV[2],
                'shown', '0', 'revealed', '0')
            redis.call('SADD', KEYS[2], ARGV[3])
            redis.call('PEXPIRE', KEYS[2], ARGV[5])
            local seq = redis.call('HINCRBY', KEYS[3], 'pushSeq', 1)
            redis.call('HSET', KEYS[3], 'type', ARGV[6], 'mode', ARGV[7], 'pushedOn', ARGV[4], 'pushId', pid,
                'q', ARGV[1], 'shown', '0', 'revealed', '0')
            redis.call('PEXPIRE', KEYS[3], ARGV[5])
            redis.call('SET', KEYS[4], 'OPEN', 'PX', ARGV[5])
            local closed, closedQ = '', ''
            if prev and prevOpen == '1' then
              closed = prev
              if prevQ and prevQ ~= ARGV[3] then closedQ = prevQ end
            end
            return pid .. '|' .. closed .. '|' .. closedQ .. '|' .. seq
            """, String.class);

    /** KEYS: room, q:state. ARGV: pushId ('' = any), questionId. */
    private static final RedisScript<String> CLOSE = RedisScript.of("""
            if ARGV[1] ~= '' and redis.call('HGET', KEYS[1], 'pushId') ~= ARGV[1] then return 'NOT_CURRENT' end
            if redis.call('GET', KEYS[2]) ~= 'OPEN' then return '0' end
            redis.call('SET', KEYS[2], 'CLOSING', 'KEEPTTL')
            if redis.call('HGET', KEYS[1], 'qid') == ARGV[2] then redis.call('HSET', KEYS[1], 'open', '0') end
            return '1'
            """, String.class);

    private static final RedisScript<String> MARK_CLOSED = RedisScript.of("""
            if redis.call('GET', KEYS[1]) == 'CLOSING' then redis.call('SET', KEYS[1], 'CLOSED', 'KEEPTTL') end
            return '1'
            """, String.class);

    /** KEYS: room, q:state. */
    private static final RedisScript<String> REOPEN = RedisScript.of("""
            if redis.call('HGET', KEYS[1], 'pushId') ~= ARGV[1] then return '0' end
            if redis.call('HGET', KEYS[1], 'status') == 'ENDED' then return '0' end
            redis.call('HSET', KEYS[1], 'open', '1', 'endsAt', ARGV[2])
            redis.call('SET', KEYS[2], 'OPEN', 'PX', ARGV[3])
            return '1'
            """, String.class);

    /** KEYS: room, q:meta (also marked there, for the question history). ARGV: pushId, field. */
    private static final RedisScript<String> MARK = RedisScript.of("""
            if redis.call('HGET', KEYS[1], 'pushId') ~= ARGV[1] then return '0' end
            redis.call('HSET', KEYS[1], ARGV[2], '1')
            if redis.call('HGET', KEYS[2], 'pushId') == ARGV[1] then redis.call('HSET', KEYS[2], ARGV[2], '1') end
            return '1'
            """, String.class);

    /**
     * KEYS: room, q:ans, q:resp, cnt, words, texts. ARGV: pushId, userId, now, graceMs, response, option ids
     * (0x1F separated), words (0x1F separated), text JSON, ttl.
     */
    private static final RedisScript<String> SUBMIT = RedisScript.of("""
            local cur = redis.call('HGET', KEYS[1], 'pushId')
            if not cur then return 'NO_ACTIVE_QUESTION' end
            if cur ~= ARGV[1] then return 'NOT_CURRENT_QUESTION' end
            if redis.call('HGET', KEYS[1], 'open') ~= '1' then return 'ANSWERS_STOPPED' end
            if redis.call('HGET', KEYS[1], 'status') ~= 'LIVE' then return 'ANSWERS_STOPPED' end
            local e = redis.call('HGET', KEYS[1], 'endsAt')
            if e and e ~= '' and tonumber(ARGV[3]) > tonumber(e) + tonumber(ARGV[4]) then return 'ANSWERS_STOPPED' end
            if redis.call('SADD', KEYS[2], ARGV[2]) == 0 then return 'ALREADY_ANSWERED' end
            redis.call('HSET', KEYS[3], ARGV[2], ARGV[5])
            redis.call('HINCRBY', KEYS[4], 'total', 1)
            for c in string.gmatch(ARGV[6], '[^\\31]+') do redis.call('HINCRBY', KEYS[4], 'c:' .. c, 1) end
            if ARGV[7] ~= '' then
              for w in string.gmatch(ARGV[7], '[^\\31]+') do redis.call('ZINCRBY', KEYS[5], 1, w) end
              redis.call('PEXPIRE', KEYS[5], ARGV[9])
            end
            if ARGV[8] ~= '' then
              redis.call('RPUSH', KEYS[6], ARGV[8])
              redis.call('PEXPIRE', KEYS[6], ARGV[9])
            end
            redis.call('PEXPIRE', KEYS[2], ARGV[9])
            redis.call('PEXPIRE', KEYS[3], ARGV[9])
            redis.call('PEXPIRE', KEYS[4], ARGV[9])
            return 'RECORDED'
            """, String.class);

    /** Learner socket joins: distinct learners capped atomically; a second tab of the same learner is not new. */
    private static final RedisScript<Long> JOIN = RedisScript.of("""
            if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
              redis.call('HINCRBY', KEYS[1], ARGV[1], 1)
            else
              if redis.call('HLEN', KEYS[1]) >= tonumber(ARGV[2]) then return -1 end
              redis.call('HSET', KEYS[1], ARGV[1], 1)
            end
            redis.call('PEXPIRE', KEYS[1], ARGV[3])
            redis.call('HSET', KEYS[2], ARGV[1], ARGV[4])
            redis.call('PEXPIRE', KEYS[2], ARGV[3])
            return redis.call('HLEN', KEYS[1])
            """, Long.class);

    /** Returns "connected,still": still = 1 when the learner has another socket open (other tab, other pod). */
    private static final RedisScript<String> LEAVE = RedisScript.of("""
            local still = 1
            if redis.call('HINCRBY', KEYS[1], ARGV[1], -1) <= 0 then
              redis.call('HDEL', KEYS[1], ARGV[1])
              still = 0
            end
            return redis.call('HLEN', KEYS[1]) .. ',' .. still
            """, String.class);

    static final String SEPARATOR = "\u001f";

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

    public static String room(String code) {
        return "rts:{" + code + "}:room";
    }

    private static String conn(String code) {
        return "rts:{" + code + "}:conn";
    }

    private static String names(String code) {
        return "rts:{" + code + "}:names";
    }

    private static String pcs(String code) {
        return "rts:{" + code + "}:pcs";
    }

    private static String qids(String code) {
        return "rts:{" + code + "}:qids";
    }

    static String qKey(String code, String questionId, String suffix) {
        return "rts:{" + code + "}:q:" + questionId + ":" + suffix;
    }

    private static String pushKey(String code, String pushId, String suffix) {
        return "rts:{" + code + "}:" + pushId + ":" + suffix;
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
        return off(redis.<String, String>opsForHash().entries(room(code))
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
        return run(REMEMBER_IDS, List.of(room(code)), ids.programId(), ids.batchId(), ids.sessionId(),
                ids.groupId(), ttl.toMillis()).then();
    }

    // ---------------------------------------------------------------- lifecycle

    @Override
    public Mono<StartResult> start(String code, String coordinatorId) {
        return run(START, List.of(room(code)), code, coordinatorId, ttl.toMillis()).flatMap(r -> "ENDED".equals(r)
                ? Mono.error(new RtsError("NOT_LIVE", "This live session has ended; use Run again for a new run"))
                : view(code).map(v -> new StartResult(v, "1".equals(r))));
    }

    @Override
    public Mono<SessionView> pause(String code, long now) {
        return run(TRANSITION, List.of(room(code)), "LIVE", "PAUSED", now).filter("1"::equals).flatMap(ok -> view(code));
    }

    @Override
    public Mono<SessionView> resume(String code) {
        return run(TRANSITION, List.of(room(code)), "PAUSED", "LIVE", 0).filter("1"::equals).flatMap(ok -> view(code));
    }

    @Override
    public Mono<SessionView> end(String code) {
        return view(code).flatMap(before -> run(END, List.of(room(code)), ttlAfterEnd.toMillis())
                .filter("1"::equals)
                .flatMap(ok -> expireAfterEnd(code, before.pushCount()).thenReturn(before)));
    }

    /**
     * Every live key of the room goes 1 h after the end (rts.room.ttl-after-end), not 12 h after its last write. The
     * room key itself is set by the END script. Kept for the full rts.room.ttl: each question's responses, meta and
     * state, which the outbox still needs if Kafka was down when the room ended.
     */
    private Mono<Void> expireAfterEnd(String code, int pushCount) {
        List<String> keys = new ArrayList<>(List.of(conn(code), names(code), pcs(code)));
        for (int i = 1; i <= pushCount; i++) {
            for (String suffix : List.of("cnt", "words", "texts", "dlv", "dlvf")) {
                keys.add(pushKey(code, "P-" + i, suffix));
            }
        }
        Flux<String> answered = redis.opsForSet().members(qids(code)).map(qid -> qKey(code, qid, "ans"));
        return off(Flux.concat(Flux.fromIterable(keys), answered).flatMap(k -> redis.expire(k, ttlAfterEnd)).then());
    }

    // ---------------------------------------------------------------- questions

    @Override
    public Mono<PushResult> push(String code, Question q, Long endsAt, long now) {
        String qid = q.questionId();
        return run(PUSH, List.of(room(code), qids(code), qKey(code, qid, "meta"), qKey(code, qid, "state")),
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
        return run(CLOSE, List.of(room(code), qKey(code, questionId, "state")), pushId, questionId).flatMap(r ->
                "NOT_CURRENT".equals(r) ? Mono.error(new RtsError("NOT_CURRENT_QUESTION",
                        "pushId is not the current question")) : Mono.just("1".equals(r)));
    }

    @Override
    public Mono<Void> markClosed(String code, String questionId) {
        return run(MARK_CLOSED, List.of(qKey(code, questionId, "state"))).then();
    }

    @Override
    public Mono<PushView> reopen(String code, String pushId, String questionId, Long endsAt) {
        return run(REOPEN, List.of(room(code), qKey(code, questionId, "state")), pushId, endsAt, ttl.toMillis())
                .filter("1"::equals).flatMap(ok -> view(code)).mapNotNull(SessionView::current);
    }

    @Override
    public Mono<PushView> mark(String code, String pushId, String questionId, String field) {
        return run(MARK, List.of(room(code), qKey(code, questionId, "meta")), pushId, field).filter("1"::equals)
                .flatMap(ok -> view(code)).mapNotNull(SessionView::current).filter(p -> p.pushId().equals(pushId));
    }

    @Override
    public Mono<String> submit(String code, String pushId, String questionId, String userId, String name,
            List<String> choice, List<String> words, String text, String response, long now, long graceMs) {
        String choices = choice == null ? "" : String.join(SEPARATOR, choice);
        String w = words == null ? "" : String.join(SEPARATOR, words);
        String t;
        try {
            t = text == null ? "" : mapper.writeValueAsString(new TextAnswer(userId, name, text));
        } catch (Exception e) {
            return Mono.error(e);
        }
        return run(SUBMIT, List.of(room(code), qKey(code, questionId, "ans"), qKey(code, questionId, "resp"),
                pushKey(code, pushId, "cnt"), pushKey(code, pushId, "words"), pushKey(code, pushId, "texts")),
                pushId, userId, now, graceMs, response, choices, w, t, ttl.toMillis());
    }

    @Override
    public Mono<List<TextAnswer>> textAnswers(String code, String pushId) {
        return off(redis.opsForList().range(pushKey(code, pushId, "texts"), 0, -1).map(json -> {
            try {
                return mapper.readValue(json, TextAnswer.class);
            } catch (Exception e) {
                throw new IllegalStateException("Bad text answer", e);
            }
        }).collectList());
    }

    @Override
    public Mono<Boolean> hasAnswered(String code, String questionId, String userId) {
        return off(redis.opsForSet().isMember(qKey(code, questionId, "ans"), userId));
    }

    @Override
    public Mono<Long> answered(String code, String pushId) {
        return off(redis.<String, String>opsForHash().get(pushKey(code, pushId, "cnt"), "total")
                .map(Long::valueOf).defaultIfEmpty(0L));
    }

    @Override
    public Mono<Map<String, Object>> results(String code, PushView push) {
        String pushId = push.pushId();
        Question q = push.question();
        Mono<Map<String, String>> counts = off(redis.<String, String>opsForHash().entries(pushKey(code, pushId, "cnt"))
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
                    .reverseRangeWithScores(pushKey(code, pushId, "words"), Range.closed(0L, (long) Results.TOP_WORDS - 1))
                    .map(t -> List.<Object>of(t.getValue(), t.getScore().longValue()))
                    .collectList().publishOn(worker))
                    .map(t -> Results.words(pushId, Long.parseLong(t.getT1().getOrDefault("total", "0")), t.getT2()));
        }
        return counts.map(h -> Results.text(pushId, Long.parseLong(h.getOrDefault("total", "0"))));
    }

    @Override
    public Mono<Map<String, String>> responses(String code, String questionId) {
        return off(redis.<String, String>opsForHash().entries(qKey(code, questionId, "resp"))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    @Override
    public Mono<Map<String, String>> questionMeta(String code, String questionId) {
        return off(redis.<String, String>opsForHash().entries(qKey(code, questionId, "meta"))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    @Override
    public Mono<List<SessionView.AskedQuestion>> askedQuestions(String code) {
        return off(redis.opsForSet().members(qids(code)).collectList())
                .flatMapMany(Flux::fromIterable)
                .flatMap(qid -> askedQuestion(code, qid), 8)
                .collectSortedList(Comparator.comparing(SessionView.AskedQuestion::pushedOn,
                        Comparator.nullsLast(Comparator.naturalOrder())));
    }

    /** One question of the room's history: meta, state, who answered, and the results of its latest push. */
    private Mono<SessionView.AskedQuestion> askedQuestion(String code, String qid) {
        Mono<Map<String, String>> meta = questionMeta(code, qid);
        Mono<String> state = off(redis.opsForValue().get(qKey(code, qid, "state"))).defaultIfEmpty("");
        Mono<Long> answered = off(redis.opsForSet().size(qKey(code, qid, "ans"))).defaultIfEmpty(0L);
        return Mono.zip(meta, state, answered).flatMap(t -> {
            Map<String, String> m = t.getT1();
            String pushId = m.get("pushId");
            boolean shown = "1".equals(m.get("shown"));
            boolean revealed = "1".equals(m.get("revealed"));
            Question q = pushId == null || m.get("q") == null ? null : readQuestion(m.get("q"));
            Mono<Map<String, Object>> results = q == null ? Mono.just(Map.of())
                    : results(code, new PushView(pushId, q, false, null, shown, revealed));
            String status = "OPEN".equals(t.getT2()) ? "OPEN" : "CLOSED";
            return results.map(r -> new SessionView.AskedQuestion(qid, m.get("type"), m.get("mode"), status,
                    (int) parseLong(m.getOrDefault("pushSeq", "0")).longValue(), parseLong(m.get("pushedOn")), pushId,
                    t.getT3(), shown, revealed, r.isEmpty() ? null : r));
        });
    }

    // ---------------------------------------------------------------- who is connected

    @Override
    public Mono<Long> join(String code, String userId, String name, int max) {
        return run(JOIN, List.of(conn(code), names(code)), userId, max, ttl.toMillis(), name);
    }

    @Override
    public Mono<List<Participant>> participants(String code) {
        Mono<Map<String, String>> names = redis.<String, String>opsForHash().entries(names(code))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue);
        Mono<List<String>> connected = redis.<String, String>opsForHash().keys(conn(code)).collectList();
        return off(Mono.zip(names, connected)).map(t -> t.getT1().entrySet().stream()
                .map(e -> new Participant(e.getKey(), e.getValue(), t.getT2().contains(e.getKey())))
                .sorted(Comparator.comparing(Participant::name, String.CASE_INSENSITIVE_ORDER))
                .toList());
    }

    @Override
    public Mono<Long> joinedCount(String code) {
        return off(redis.opsForHash().size(names(code)));
    }

    @Override
    public Mono<SessionView.Left> leave(String code, String userId) {
        return run(LEAVE, List.of(conn(code)), userId).map(r -> {
            String[] p = r.split(",");
            return new SessionView.Left(Long.parseLong(p[0]), "1".equals(p[1]));
        });
    }

    @Override
    public Mono<Long> connected(String code) {
        return off(redis.opsForHash().size(conn(code)));
    }

    @Override
    public Mono<Long> pcJoin(String code, String connId) {
        return off(redis.opsForSet().add(pcs(code), connId).then(redis.expire(pcs(code), ttl))
                .then(redis.opsForSet().size(pcs(code))));
    }

    @Override
    public Mono<Long> pcLeave(String code, String connId) {
        return off(redis.opsForSet().remove(pcs(code), connId).then(redis.opsForSet().size(pcs(code))));
    }

    @Override
    public Mono<Long> pcCount(String code) {
        return off(redis.opsForSet().size(pcs(code)));
    }

    // ---------------------------------------------------------------- delivery

    @Override
    public Mono<Void> addDelivery(String code, String pushId, long delivered, Collection<String> failed) {
        String dlv = pushKey(code, pushId, "dlv");
        Mono<Boolean> ok = redis.opsForHash().increment(dlv, "ok", delivered).then(redis.expire(dlv, ttl));
        if (failed.isEmpty()) {
            return off(ok.then());
        }
        String dlvf = pushKey(code, pushId, "dlvf");
        return off(ok.then(redis.opsForSet().add(dlvf, failed.toArray(String[]::new))).then(redis.expire(dlvf, ttl))
                .then());
    }

    @Override
    public Mono<Delivery> delivery(String code, String pushId) {
        Mono<Long> ok = redis.<String, String>opsForHash().get(pushKey(code, pushId, "dlv"), "ok")
                .map(Long::valueOf).defaultIfEmpty(0L);
        Mono<List<String>> failed = redis.opsForSet().members(pushKey(code, pushId, "dlvf")).take(500).collectList();
        return off(Mono.zip(ok, failed)).map(t -> new Delivery(t.getT1(), t.getT2()));
    }
}
