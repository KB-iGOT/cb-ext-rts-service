package com.igot.cb.rtsapi.support;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Fixed-window limit of write calls per user, in Redis (shared by all pods). One key per user per window
 * (rts:rl:write:{userId}:{window number}); its TTL (rtsapi.rate-limit.key-ttl, default 2 min) is set on every call, so a
 * key never stays without expiry. Window, TTL and Redis timeout come from rtsapi.rate-limit.*. If
 * Redis can't be reached the call is let through (logged): the limit protects against abuse, it is not an access
 * control.
 */
@Component
public class RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RateLimiter.class);

    private final ReactiveStringRedisTemplate redis;
    private final int writesPerMinute;
    private final long windowMillis;
    private final Duration keyTtl;
    private final Duration redisTimeout;

    public RateLimiter(ReactiveStringRedisTemplate redis, RtsApiSettings settings) {
        this.redis = redis;
        RtsApiSettings.RateLimit cfg = settings.rateLimit();
        this.writesPerMinute = cfg.writesPerMinute();
        this.windowMillis = cfg.window().toMillis();
        this.keyTtl = cfg.keyTtl();
        this.redisTimeout = cfg.redisTimeout();
    }

    public Mono<Void> checkWrite(String userId) {
        if (writesPerMinute <= 0) {
            return Mono.empty();
        }
        String key = Constants.RATE_LIMIT_KEY_PREFIX + userId + Constants.COLON
                + (System.currentTimeMillis() / windowMillis);
        return redis.opsForValue().increment(key)
                .flatMap(n -> redis.expire(key, keyTtl).thenReturn(n))
                .timeout(redisTimeout)
                .onErrorResume(e -> {
                    log.warn("Rate limit check skipped (Redis): {}", e.toString());
                    return Mono.just(0L);
                })
                .flatMap(n -> n > writesPerMinute
                        ? Mono.<Void>error(new RtsApiException(HttpStatus.TOO_MANY_REQUESTS,
                                ErrorCodes.TOO_MANY_REQUESTS, Constants.MSG_TOO_MANY_REQUESTS))
                        : Mono.<Void>empty());
    }
}
