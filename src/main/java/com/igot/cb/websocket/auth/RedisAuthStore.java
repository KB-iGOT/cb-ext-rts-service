package com.igot.cb.websocket.auth;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * <pre>
 * rts:pass:{id}   string  one-time pass {userId, name, role, view, programId, batchId, sessionId, groupId, roomKey};
 *                         written by #14 validate with EX pass-ttl, read with GETDEL so it works once
 * </pre>
 */
@Component
public class RedisAuthStore implements AuthStore {

    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final Scheduler worker = Schedulers.parallel();

    public RedisAuthStore(ReactiveStringRedisTemplate redis, ObjectMapper mapper) {
        this.redis = redis;
        this.mapper = mapper;
    }

    private static String passKey(String id) {
        return "rts:pass:" + id;
    }

    @Override
    public Mono<Void> putPass(String id, Pass pass, Duration ttl) {
        try {
            return redis.opsForValue().set(passKey(id), mapper.writeValueAsString(pass), ttl).publishOn(worker)
                    .then();
        } catch (Exception e) {
            return Mono.error(e);
        }
    }

    @Override
    public Mono<Pass> takePass(String id) {
        return redis.opsForValue().getAndDelete(passKey(id)).publishOn(worker).map(json -> {
            try {
                return mapper.readValue(json, Pass.class);
            } catch (Exception e) {
                throw new IllegalStateException("Bad pass", e);
            }
        });
    }
}
