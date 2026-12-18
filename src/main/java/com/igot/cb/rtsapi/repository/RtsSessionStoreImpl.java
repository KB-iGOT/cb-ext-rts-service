package com.igot.cb.rtsapi.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.igot.cb.redis.LuaScripts;
import com.igot.cb.redis.RedisKeys;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import com.igot.cb.websocket.store.RoomKeys;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * {@link RtsSessionStoreImpl} in the service's Redis ({@link com.igot.cb.redis.RtsSessionRedisConfig}): key {@link RedisKeys#launch} (by the run's room key), value the launch as JSON with
 * times in epoch ms. claim = SET NX PX; end = resources/redis/launch-end.lua (one atomic step).
 */
@Component
public class RtsSessionStoreImpl {

    /** What {@link #end} did. */
    public enum EndResult {
        /** It was LIVE and is now ENDED (record the end in Cassandra). */
        ENDED,
        /** It was already ended (nothing to record). */
        ALREADY_ENDED,
        /** No launch in Redis (expired or lost): record the end in Cassandra anyway. */
        NOT_FOUND
    }

    private static final Logger log = LoggerFactory.getLogger(RtsSessionStoreImpl.class);
    static final RedisScript<Long> END = LuaScripts.load("launch-end", Long.class);

    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper mapper;

    public RtsSessionStoreImpl(ReactiveStringRedisTemplate redis, ObjectMapper mapper) {
        this.redis = redis;
        this.mapper = mapper;
    }

    public Mono<Boolean> claim(RtsSessionRecord rtsSession, Duration ttl) {
        String key = key(rtsSession.programId(), rtsSession.sessionId(), rtsSession.batchId(), rtsSession.groupId());
        return Mono.fromCallable(() -> toJson(rtsSession))
                .flatMap(json -> redis.opsForValue().setIfAbsent(key, json, ttl))
                .map(Boolean.TRUE::equals)
                .onErrorMap(e -> !(e instanceof RtsApiException), e -> {
                    log.warn("Launch claim in Redis failed for {}: {}", key, e.toString());
                    return RtsApiException.tryAgain();
                });
    }

    public Mono<RtsSessionRecord> find(String programId, String sessionId, String batchId, String groupId) {
        String key = key(programId, sessionId, batchId, groupId);
        return redis.opsForValue().get(key)
                .flatMap(json -> Mono.justOrEmpty(fromJson(json, key)))
                .onErrorResume(e -> {
                    log.warn("Launch read from Redis failed for {}: {}", key, e.toString());
                    return Mono.empty();
                });
    }

    public Mono<Void> remove(String programId, String sessionId, String batchId, String groupId) {
        String key = key(programId, sessionId, batchId, groupId);
        return redis.delete(key)
                .onErrorResume(e -> {
                    log.warn("Launch remove from Redis failed for {}: {}", key, e.toString());
                    return Mono.just(0L);
                })
                .then();
    }

    public Mono<EndResult> end(String programId, String sessionId, String batchId, String groupId, String endedBy,
            Instant endedOn, String endReason) {
        String key = key(programId, sessionId, batchId, groupId);
        return redis.execute(END, List.of(key), List.of(nullToEmpty(endedBy),
                        String.valueOf(endedOn.toEpochMilli()), nullToEmpty(endReason)))
                .next()
                .map(RtsSessionStoreImpl::endResult)
                .onErrorMap(e -> {
                    log.warn("Launch end in Redis failed for {}: {}", key, e.toString());
                    return RtsApiException.tryAgain();
                });
    }

    static String key(String programId, String sessionId, String batchId, String groupId) {
        return RedisKeys.launch(RoomKeys.of(programId, batchId, sessionId, groupId));
    }

    static EndResult endResult(Long r) {
        if (r == null || r < 0) {
            return EndResult.NOT_FOUND;
        }
        return r == 1 ? EndResult.ENDED : EndResult.ALREADY_ENDED;
    }

    String toJson(RtsSessionRecord l) throws JsonProcessingException {
        ObjectNode n = mapper.createObjectNode();
        n.put(Constants.KEY_PROGRAM_ID, l.programId());
        n.put(Constants.KEY_SESSION_ID, l.sessionId());
        n.put(Constants.KEY_BATCH_ID, l.batchId());
        n.put(Constants.KEY_GROUP_ID, l.groupId());
        n.put(Constants.RESOURCE_SOURCE_PROGRAM_ID, l.sourceProgramId());
        n.put(Constants.RESOURCE_SOURCE_SESSION_ID, l.sourceSessionId());
        n.put(Constants.KEY_RTS_CODE, l.rtsCode());
        n.put(Constants.KEY_LIVE_STATUS, l.liveStatus());
        n.put(Constants.KEY_LAUNCHED_BY, l.launchedBy());
        n.put(Constants.KEY_LAUNCHED_ON, millis(l.launchedOn()));
        n.put(Constants.KEY_ENDED_ON, millis(l.endedOn()));
        n.put(Constants.KEY_END_REASON, l.endReason());
        return mapper.writeValueAsString(n);
    }

    /** The launch in a JSON value; an unreadable value is logged and treated as no launch. */
    Optional<RtsSessionRecord> fromJson(String json, String key) {
        try {
            JsonNode n = mapper.readTree(json);
            return Optional.of(new RtsSessionRecord(text(n, Constants.KEY_PROGRAM_ID),
                    text(n, Constants.KEY_SESSION_ID),
                    text(n, Constants.KEY_BATCH_ID), text(n, Constants.KEY_GROUP_ID),
                    text(n, Constants.RESOURCE_SOURCE_PROGRAM_ID), text(n, Constants.RESOURCE_SOURCE_SESSION_ID),
                    text(n, Constants.KEY_RTS_CODE), text(n, Constants.KEY_LIVE_STATUS),
                    text(n, Constants.KEY_LAUNCHED_BY), instant(n, Constants.KEY_LAUNCHED_ON),
                    instant(n, Constants.KEY_ENDED_ON), text(n, Constants.KEY_END_REASON)));
        } catch (JsonProcessingException e) {
            log.warn("Launch in Redis unreadable for {}: {}", key, e.getOriginalMessage());
            return Optional.empty();
        }
    }

    /** A non-empty text value, else null ("" is how the end script stores "no one"). */
    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return v == null || !v.isTextual() || v.asText().isEmpty() ? null : v.asText();
    }

    private static Instant instant(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return v == null || !v.isNumber() ? null : Instant.ofEpochMilli(v.asLong());
    }

    private static Long millis(Instant i) {
        return i == null ? null : i.toEpochMilli();
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }
}
