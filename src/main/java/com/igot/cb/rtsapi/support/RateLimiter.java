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
 * Fixed-window limits per user, in Redis (shared by all pods): write calls (rts:rl:write:{userId}:{window number}) and
 * #14 validate calls (rts:rl:validate:...) and report reads (rts:rl:report:...), plus the wrong join code lockout (rts:rl:code:{userId}:{roomKey}). A window
 * key's TTL (rtsapi.rate-limit.key-ttl, default 2 min) is set on every call and a lockout key gets
 * rtsapi.rate-limit.wrong-code-lockout, so no key stays without expiry. Settings come from rtsapi.rate-limit.*. If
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
    private final int validatePerMinute;
    private final int wrongCodeAttempts;
    private final Duration wrongCodeLockout;
    private final int reportReadsPerMinute;

    public RateLimiter(ReactiveStringRedisTemplate redis, RtsApiSettings settings) {
        this.redis = redis;
        RtsApiSettings.RateLimit cfg = settings.rateLimit();
        this.writesPerMinute = cfg.writesPerMinute();
        this.windowMillis = cfg.window().toMillis();
        this.keyTtl = cfg.keyTtl();
        this.redisTimeout = cfg.redisTimeout();
        this.validatePerMinute = cfg.validatePerMinute();
        this.wrongCodeAttempts = cfg.wrongCodeAttempts();
        this.wrongCodeLockout = cfg.wrongCodeLockout();
        this.reportReadsPerMinute = cfg.reportReadsPerMinute();
    }

    public Mono<Void> checkWrite(String userId) {
        return checkWindow(Constants.RATE_LIMIT_KEY_PREFIX, userId, writesPerMinute);
    }

    /** #14 validate (LAUNCH / JOIN): rtsapi.rate-limit.validate-per-minute calls per user per window, else 429. */
    public Mono<Void> checkValidate(String userId) {
        return checkWindow(Constants.RATE_LIMIT_VALIDATE_KEY_PREFIX, userId, validatePerMinute);
    }

    /** Report reads: rtsapi.rate-limit.report-reads-per-minute calls per user per window, else 429. */
    public Mono<Void> checkReportRead(String userId) {
        return checkWindow(Constants.RATE_LIMIT_REPORT_KEY_PREFIX, userId, reportReadsPerMinute);
    }

    /**
     * Wrong join codes: true once a user has sent rtsapi.rate-limit.wrong-code-attempts wrong codes for this room within
     * the lockout (rts:rl:code:{userId}:{roomKey}); the lockout runs from the first wrong code. Redis problems: false.
     */
    public Mono<Boolean> wrongCodeLocked(String userId, String roomKey) {
        if (wrongCodeAttempts <= 0) {
            return Mono.just(false);
        }
        return redis.opsForValue().get(wrongCodeKey(userId, roomKey))
                .map(n -> Long.parseLong(n) >= wrongCodeAttempts)
                .defaultIfEmpty(false)
                .timeout(redisTimeout)
                .onErrorResume(e -> {
                    log.warn("Wrong-code check skipped (Redis): {}", e.toString());
                    return Mono.just(false);
                });
    }

    /** Counts one wrong join code for this user and room; the key lives rtsapi.rate-limit.wrong-code-lockout. */
    public Mono<Void> recordWrongCode(String userId, String roomKey) {
        if (wrongCodeAttempts <= 0) {
            return Mono.empty();
        }
        String key = wrongCodeKey(userId, roomKey);
        return redis.opsForValue().increment(key)
                .flatMap(n -> n == 1 ? redis.expire(key, wrongCodeLockout).thenReturn(n) : Mono.just(n))
                .timeout(redisTimeout)
                .doOnNext(n -> {
                    if (n >= wrongCodeAttempts) {
                        log.warn("Wrong join codes: user={} room={} attempts={}: locked for {}", userId, roomKey, n,
                                wrongCodeLockout);
                    }
                })
                .onErrorResume(e -> {
                    log.warn("Wrong-code count skipped (Redis): {}", e.toString());
                    return Mono.empty();
                })
                .then();
    }

    private static String wrongCodeKey(String userId, String roomKey) {
        return Constants.WRONG_CODE_KEY_PREFIX + userId + Constants.COLON + roomKey;
    }

    /** limit calls per user per window under prefix (0 = off); one key per window, its TTL set on every call. */
    private Mono<Void> checkWindow(String prefix, String userId, int limit) {
        if (limit <= 0) {
            return Mono.empty();
        }
        String key = prefix + userId + Constants.COLON + (System.currentTimeMillis() / windowMillis);
        return redis.opsForValue().increment(key)
                .flatMap(n -> redis.expire(key, keyTtl).thenReturn(n))
                .timeout(redisTimeout)
                .onErrorResume(e -> {
                    log.warn("Rate limit check skipped (Redis): {}", e.toString());
                    return Mono.just(0L);
                })
                .flatMap(n -> n > limit
                        ? Mono.<Void>error(new RtsApiException(HttpStatus.TOO_MANY_REQUESTS,
                                ErrorCodes.TOO_MANY_REQUESTS, Constants.MSG_TOO_MANY_REQUESTS))
                        : Mono.<Void>empty());
    }
}
