package com.igot.cb.websocket.auth;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.RtsSettings;
import com.igot.cb.websocket.auth.AuthStore.Pass;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * Resume tokens: a coordinator whose socket drops reconnects with {@code /ws?resume=...} instead of calling #14
 * validate again (no content-service / Cassandra checks on every network blip).
 *
 * <pre>
 * rts:resume:{id}  string  {pass, firstIssuedOn}; single use (GETDEL), a new token comes in every SESSION_STATE
 * </pre>
 *
 * <ul>
 * <li>Only coordinator sockets (Deck or Stage) get one; learners keep the one-time pass (their check is cheap).</li>
 * <li>While the socket is open the token lives until the cap; when the socket closes cleanly (LEAVE, END, 1000/1001)
 * it is deleted, when the connection is lost it is cut to the PC wait time + {@link #GRACE_EXTRA}.</li>
 * <li>Hard cap rts.auth.resume-max-age (default 4h) from the first validate: after that #14 must be called again, so a
 * coordinator removed from the program loses access within the cap at worst.</li>
 * </ul>
 */
@Component
public class ResumeTokens {

    /** Query parameter of the socket URL. */
    public static final String PARAM = "resume";
    /** ERROR code when the token is unknown, used, expired or past the cap (client calls #14 validate again). */
    public static final String RESUME_INVALID = "RESUME_INVALID";
    public static final String MSG_RESUME_INVALID = "Resume token invalid or expired, please validate again";
    static final String KEY_PREFIX = "rts:resume:";
    static final Duration GRACE_EXTRA = Duration.ofSeconds(30);
    private static final int MAX_TOKEN_LENGTH = 64;

    /** What a token stands for: the original pass and when #14 first issued it (the cap counts from there). */
    public record Resume(Pass pass, long firstIssuedOn) {
    }

    /** A token handed to the client and how long it is valid for, in seconds. */
    public record Issued(String token, long expiresIn) {
    }

    private final ReactiveStringRedisTemplate redis;
    private final ObjectMapper mapper;
    private final Duration maxAge;
    private final Duration grace;
    private final Clock clock;
    private final SecureRandom random = new SecureRandom();
    private final Scheduler worker = Schedulers.parallel();

    @Autowired
    public ResumeTokens(ReactiveStringRedisTemplate redis, ObjectMapper mapper, RtsSettings settings,
            @Value("${rts.auth.resume-max-age:4h}") String maxAge) {
        this(redis, mapper, DurationStyle.detectAndParse(maxAge), settings.room().pcWaitTimeout().plus(GRACE_EXTRA),
                Clock.systemUTC());
    }

    ResumeTokens(ReactiveStringRedisTemplate redis, ObjectMapper mapper, Duration maxAge, Duration grace,
            Clock clock) {
        this.redis = redis;
        this.mapper = mapper;
        this.maxAge = maxAge;
        this.grace = grace;
        this.clock = clock;
    }

    /** A new token for this coordinator pass; empty when disabled (max age 0) or the cap has passed. */
    public Mono<Issued> issue(Pass pass, long firstIssuedOn) {
        long left = firstIssuedOn + maxAge.toMillis() - clock.millis();
        if (left <= 0) {
            return Mono.empty();
        }
        byte[] b = new byte[16];
        random.nextBytes(b);
        String id = Base64.getUrlEncoder().withoutPadding().encodeToString(b);
        try {
            String json = mapper.writeValueAsString(new Resume(pass, firstIssuedOn));
            return redis.opsForValue().set(KEY_PREFIX + id, json, Duration.ofMillis(left)).publishOn(worker)
                    .thenReturn(new Issued(id, Math.max(1, left / 1000)));
        } catch (Exception e) {
            return Mono.error(e);
        }
    }

    /** The token, used up; empty if unknown, used, expired or past the cap. */
    public Mono<Resume> take(String id) {
        if (id == null || id.isBlank() || id.length() > MAX_TOKEN_LENGTH) {
            return Mono.empty();
        }
        return redis.opsForValue().getAndDelete(KEY_PREFIX + id).publishOn(worker)
                .map(json -> {
                    try {
                        return mapper.readValue(json, Resume.class);
                    } catch (Exception e) {
                        throw new IllegalStateException("Bad resume token", e);
                    }
                })
                .filter(r -> r.firstIssuedOn() + maxAge.toMillis() > clock.millis());
    }

    /** The socket holding this token closed: clean → token deleted; lost → kept only for the PC wait grace. */
    public Mono<Void> released(String id, boolean clean) {
        if (id == null) {
            return Mono.empty();
        }
        String key = KEY_PREFIX + id;
        return (clean ? redis.delete(key).then() : redis.expire(key, grace).then()).publishOn(worker);
    }
}
