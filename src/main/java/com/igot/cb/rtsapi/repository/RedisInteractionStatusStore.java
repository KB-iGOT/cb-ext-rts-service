package com.igot.cb.rtsapi.repository;

import com.igot.cb.redis.LuaScripts;
import com.igot.cb.redis.RedisKeys;
import com.igot.cb.redis.RtsSessionRedis;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** {@link InteractionStatusStore} in the RTS session Redis: one hash per interaction, changed by one Lua script. */
@Component
public class RedisInteractionStatusStore implements InteractionStatusStore {

    private static final Logger log = LoggerFactory.getLogger(RedisInteractionStatusStore.class);
    static final RedisScript<Long> CHANGE = LuaScripts.load("interaction-status", Long.class);
    static final String OP_VERSION = "VERSION";
    static final String OP_DELETE = "DELETE";
    static final String OP_LOCK = "LOCK";

    private final ReactiveStringRedisTemplate redis;

    @Autowired
    public RedisInteractionStatusStore(RtsSessionRedis redis) {
        this(redis.template());
    }

    RedisInteractionStatusStore(ReactiveStringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public Mono<Boolean> claimVersion(String groupId, Instant seenVersion, Instant newVersion) {
        return change(groupId, OP_VERSION, seenVersion, newVersion);
    }

    @Override
    public Mono<Boolean> markDeleted(String groupId) {
        return change(groupId, OP_DELETE, null, null);
    }

    @Override
    public Mono<Boolean> lock(String groupId, Instant seenVersion) {
        return change(groupId, OP_LOCK, seenVersion, null);
    }

    @Override
    public Mono<Void> forget(String groupId) {
        return redis.delete(RedisKeys.interactionStatus(groupId))
                .onErrorResume(e -> {
                    log.warn("Interaction status not dropped from Redis: group={} {}", groupId, e.toString());
                    return Mono.just(0L);
                })
                .then();
    }

    private Mono<Boolean> change(String groupId, String op, Instant seenVersion, Instant newVersion) {
        String key = RedisKeys.interactionStatus(groupId);
        return redis.execute(CHANGE, List.of(key), List.of(op, millis(seenVersion), millis(newVersion),
                        String.valueOf(Constants.INTERACTION_STATUS_TTL.toMillis())))
                .next()
                .map(r -> r == 1L)
                .defaultIfEmpty(false)
                .doOnNext(changed -> log.debug("Interaction status {}: group={} changed={}", op, groupId, changed))
                .onErrorMap(e -> !(e instanceof RtsApiException), e -> {
                    log.warn("Interaction status {} in Redis failed: group={} {}", op, groupId, e.toString());
                    return RtsApiException.tryAgain();
                });
    }

    private static String millis(Instant i) {
        return i == null ? "" : String.valueOf(i.toEpochMilli());
    }
}
