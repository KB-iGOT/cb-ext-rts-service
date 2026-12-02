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
 * Fixed-window limit of write calls per user per minute, in Redis (shared by all pods). If Redis can't be reached the
 * call is let through (logged): the limit protects against abuse, it is not an access control.
 */
@Component
public class RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RateLimiter.class);

    private final ReactiveStringRedisTemplate redis;
    private final int writesPerMinute;

    public RateLimiter(ReactiveStringRedisTemplate redis, RtsApiSettings settings) {
        this.redis = redis;
        this.writesPerMinute = settings.rateLimit().writesPerMinute();
    }

    public Mono<Void> checkWrite(String userId) {
        if (writesPerMinute <= 0) {
            return Mono.empty();
        }
        String key = Constants.RATE_LIMIT_KEY_PREFIX + userId + Constants.COLON + (System.currentTimeMillis() / 60_000);
        return redis.opsForValue().increment(key)
                .flatMap(n -> (n == 1 ? redis.expire(key, Duration.ofMinutes(2)) : Mono.just(true)).thenReturn(n))
                .timeout(Duration.ofSeconds(1))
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
