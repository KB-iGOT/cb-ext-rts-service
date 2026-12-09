package com.igot.cb.websocket.events;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.websocket.store.RoomKeys;
import com.igot.cb.RtsSettings;
import com.igot.cb.websocket.store.SessionStore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.Limit;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * The room's events to Kafka (Tech Design 4.6.1, Protocol §14), through an outbox in Redis so nothing is lost when
 * Kafka is slow or down:
 * <ul>
 * <li>RTS_QUESTION_RESPONSES: once per question close (next question, Stop, TIMER from the PC's screen, session
 * end), with every answer to it. Nothing is sent per answer.</li>
 * <li>RTS_SESSION_ENDED: once, after the last question's event.</li>
 * </ul>
 * Each event is built once and kept until Kafka acknowledges it; a room's events are sent strictly in order:
 * <pre>
 * rts:{rk}:out:{questionId} / rts:{rk}:out:~end  string  the event JSON (rts.room.ttl)
 * rts:{rk}:pending                               zset    questionId / ~end -> queued at (send order)
 * rts:{rk}:flushlock                             string  one pod sends a room's events at a time (30 s)
 * rts:flush                                      zset    roomKey -> oldest unsent event (retry loop of every pod)
 * </pre>
 * The question is marked CLOSED only after the ack; until then its answers stay in Redis. Same event sent twice
 * (retry, two pods) is harmless: the consumer writes fixed keys.
 */
@Component
public class RoomEvents {

    private static final Logger log = LoggerFactory.getLogger(RoomEvents.class);
    static final String END = "~end";
    private static final String FLUSH = "rts:flush";
    /** Keeps the oldest time a room has had unsent events (ZADD NX). */
    private static final RedisScript<Long> FLUSH_ADD = RedisScript.of(
            "return redis.call('ZADD', KEYS[1], 'NX', ARGV[2], ARGV[1])", Long.class);

    private final SessionStore store;
    private final ReactiveStringRedisTemplate redis;
    private final EventSender sender;
    private final ObjectMapper mapper;
    private final Duration ttl;
    private final Duration retryAfter;
    private final String pod;
    private final Scheduler worker = Schedulers.parallel();

    public RoomEvents(SessionStore store, ReactiveStringRedisTemplate redis, EventSender sender, ObjectMapper mapper,
            RtsSettings settings, @Value("${pod.name}") String pod) {
        this.store = store;
        this.redis = redis;
        this.sender = sender;
        this.mapper = mapper;
        this.ttl = settings.room().ttl();
        this.retryAfter = settings.kafka().retryAfter();
        this.pod = pod;
    }

    private static String out(String code, String member) {
        return "rts:{" + code + "}:out:" + member;
    }

    private static String pending(String code) {
        return "rts:{" + code + "}:pending";
    }

    private static String lock(String code) {
        return "rts:{" + code + "}:flushlock";
    }

    /** closedReason: NEXT, STOPPED, TIMER or SESSION_END. Completes when sent or queued for the retry loop. */
    public Mono<Void> questionClosed(String code, String questionId, String closedReason, long closedOn) {
        return store.view(code).flatMap(v -> {
            if (v.ids() == null || !v.ids().complete()) {
                log.debug("Room {} has no program/batch/session/group ids: no event for {}", code, questionId);
                return Mono.<Void>empty();
            }
            return Mono.zip(store.questionMeta(code, questionId), store.responses(code, questionId))
                    .map(t -> questionEvent(v.ids(), questionId, closedReason, closedOn, t.getT1(), t.getT2()))
                    .flatMap(json -> enqueue(code, questionId, json))
                    .then(flushSoon(code));
        }).onErrorResume(e -> {
            log.warn("Event for question {} in {} not queued: {}", questionId, code, e.toString());
            return Mono.empty();
        });
    }

    /** endedBy: the coordinator who pressed End, or null (COORDINATOR_LEFT, COORDINATOR_TIMEOUT). */
    public Mono<Void> sessionEnded(String code, RoomKeys.Ids ids, String endReason, String endedBy, long endedOn) {
        if (ids == null || !ids.complete()) {
            return Mono.empty();
        }
        return store.joinedCount(code).map(n -> {
            ObjectNode e = base("RTS_SESSION_ENDED", ids, ids.programId() + ":" + ids.batchId() + ":"
                    + ids.sessionId() + ":" + ids.groupId() + ":end");
            e.put("endReason", endReason);
            e.put("endedOn", endedOn);
            if (endedBy == null) {
                e.putNull("endedBy");
            } else {
                e.put("endedBy", endedBy);
            }
            e.put("joinedCount", n);
            return json(e);
        }).flatMap(json -> enqueue(code, END, json)).then(flushSoon(code)).onErrorResume(e -> {
            log.warn("End event of {} not queued: {}", code, e.toString());
            return Mono.empty();
        });
    }

    private String questionEvent(RoomKeys.Ids ids, String questionId, String closedReason, long closedOn,
            Map<String, String> meta, Map<String, String> responses) {
        int pushSeq = Integer.parseInt(meta.getOrDefault("pushSeq", "1"));
        ObjectNode e = base("RTS_QUESTION_RESPONSES", ids, ids.programId() + ":" + ids.batchId() + ":"
                + ids.sessionId() + ":" + ids.groupId() + ":" + questionId + ":" + pushSeq);
        e.put("questionId", questionId);
        e.put("questionType", meta.get("type"));
        e.put("mode", meta.get("mode"));
        e.put("pushSeq", pushSeq);
        e.put("closedReason", closedReason);
        if (meta.get("pushedOn") != null) {
            e.put("pushedOn", Long.parseLong(meta.get("pushedOn")));
        }
        e.put("closedOn", closedOn);
        List<ObjectNode> items = new ArrayList<>();
        responses.forEach((userId, r) -> {
            try {
                ObjectNode n = mapper.createObjectNode();
                n.put("userId", userId);
                n.setAll((ObjectNode) mapper.readTree(r));
                items.add(n);
            } catch (Exception ex) {
                log.warn("Bad response of {} to {}: {}", userId, questionId, ex.toString());
            }
        });
        items.sort(Comparator.comparingLong(n -> n.path("answeredOn").asLong()));
        ArrayNode arr = e.putArray("responses");
        items.forEach(arr::add);
        return json(e);
    }

    private ObjectNode base(String eid, RoomKeys.Ids ids, String eventId) {
        ObjectNode e = mapper.createObjectNode();
        e.put("eid", eid);
        e.put("eventId", eventId);
        e.put("programId", ids.programId());
        e.put("batchId", ids.batchId());
        e.put("sessionId", ids.sessionId());
        e.put(Constants.KEY_GROUP_ID, ids.groupId());
        return e;
    }

    private String json(JsonNode n) {
        try {
            return mapper.writeValueAsString(n);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private Mono<Void> enqueue(String code, String member, String json) {
        long now = System.currentTimeMillis();
        return redis.opsForValue().set(out(code, member), json, ttl)
                .then(redis.opsForZSet().add(pending(code), member, now))
                .then(redis.expire(pending(code), ttl))
                .then(redis.execute(FLUSH_ADD, List.of(FLUSH), List.of(code, Long.toString(now))).then())
                .publishOn(worker).then();
    }

    /** Flush now; if another pod is sending this room's events, try again a few times (then the retry loop). */
    private Mono<Void> flushSoon(String code) {
        return Mono.defer(() -> flush(code)).filter(Boolean::booleanValue)
                .repeatWhenEmpty(6, f -> f.delayElements(Duration.ofMillis(500)))
                .then();
    }

    /**
     * Sends the room's queued events in order, stopping at the first failure (the retry loop tries again later).
     * Only one pod at a time (lock, 30 s). false: another pod holds the lock.
     */
    Mono<Boolean> flush(String code) {
        String owner = pod + "-" + System.nanoTime();
        return redis.opsForValue().setIfAbsent(lock(code), owner, Duration.ofSeconds(30)).publishOn(worker)
                .flatMap(locked -> !locked ? Mono.just(false) : sendPending(code)
                        .then(redis.opsForZSet().size(pending(code)))
                        .flatMap(left -> left == 0 ? redis.opsForZSet().remove(FLUSH, code).then()
                                : Mono.<Void>empty())
                        .onErrorResume(e -> Mono.empty())
                        .then(redis.opsForValue().get(lock(code)).filter(owner::equals)
                                .flatMap(o -> redis.delete(lock(code))).then())
                        .publishOn(worker)
                        .thenReturn(true));
    }

    private Mono<Void> sendPending(String code) {
        return redis.opsForZSet().range(pending(code), Range.unbounded()).collectList().publishOn(worker)
                .flatMap(members -> Flux.fromIterable(members).concatMap(m -> sendOne(code, m)
                        // stop at the first failure: later events must not overtake it
                        .thenReturn(Boolean.TRUE)
                        .onErrorResume(e -> {
                            log.warn("Event {} of {} not acknowledged by Kafka (will retry): {}", m, code,
                                    e.toString());
                            return Mono.just(Boolean.FALSE);
                        }))
                        .takeUntil(ok -> !ok)
                        .then());
    }

    private Mono<Void> sendOne(String code, String member) {
        return redis.opsForValue().get(out(code, member)).publishOn(worker)
                .flatMap(json -> {
                    String key;
                    try {
                        JsonNode n = mapper.readTree(json);
                        key = n.path("programId").asText() + "|" + n.path("batchId").asText() + "|"
                                + n.path("sessionId").asText() + "|"
                                // events queued before the rename carry "groupId"
                                + n.path(Constants.KEY_GROUP_ID).asText(n.path(Constants.LEGACY_KEY_GROUP_ID).asText());
                    } catch (Exception e) {
                        return Mono.error(e);
                    }
                    return sender.send(key, json).then(Mono.defer(() -> {
                        log.info("Event {} of room {} sent", END.equals(member) ? "RTS_SESSION_ENDED"
                                : "RTS_QUESTION_RESPONSES " + member, code);
                        return END.equals(member) ? Mono.<Void>empty() : store.markClosed(code, member);
                    }));
                })
                // sent, or the event is gone (expired): either way it leaves the queue
                .then(redis.opsForZSet().remove(pending(code), member))
                .then(redis.delete(out(code, member)))
                .then();
    }

    /** Retry loop (every pod, every heartbeat): rooms whose oldest unsent event is older than retry-after. */
    public Mono<Void> retry() {
        long cutoff = System.currentTimeMillis() - retryAfter.toMillis();
        return redis.opsForZSet().rangeByScore(FLUSH, Range.closed(0d, (double) cutoff), Limit.limit().count(50))
                .publishOn(worker)
                .concatMap(code -> flush(code).onErrorResume(e -> Mono.just(false)))
                .then();
    }
}
