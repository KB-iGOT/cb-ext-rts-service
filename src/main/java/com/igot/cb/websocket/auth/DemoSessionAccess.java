package com.igot.cb.websocket.auth;

import com.igot.cb.websocket.store.RedisSessionStore;
import com.igot.cb.websocket.store.RoomKeys;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.RtsSettings;
import com.igot.cb.IdentityVerifier.Identity;
import java.util.List;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * rts.auth.access=demo: stands in for the Cassandra checks of #14 until the REST module's question store exists.
 * Role from the token (a coordinator role at rts.auth.jwt.role-claim = COORDINATOR, else PARTICIPANT); no batch,
 * enrolment or join-code checks. The session's live status (the link row's live_status in the real design) is kept
 * in Redis next to the room ({@code rts:{rk}:link}): LAUNCH sets it LIVE once; learners need LIVE; an ENDED room
 * refuses everyone. Never use where real batches run: anyone with a coordinator role can launch any session.
 */
@Component
@ConditionalOnProperty(name = "rts.auth.access", havingValue = "demo", matchIfMissing = true)
public class DemoSessionAccess implements SessionAccess {

    /** KEYS: link, room. ARGV: action, role, userId, now, ttl. Returns liveStatus|launchedOn or an error code. */
    private static final RedisScript<String> CHECK = RedisScript.of("""
            if redis.call('HGET', KEYS[2], 'status') == 'ENDED' then return 'RTS_RUN_ENDED' end
            local live = redis.call('HGET', KEYS[1], 'liveStatus') or 'NOT_STARTED'
            if ARGV[1] == 'LAUNCH' then
              if ARGV[2] ~= 'COORDINATOR' then return 'RTS_FORBIDDEN' end
              if live == 'NOT_STARTED' then
                redis.call('HSET', KEYS[1], 'liveStatus', 'LIVE', 'launchedBy', ARGV[3], 'launchedOn', ARGV[4])
                redis.call('PEXPIRE', KEYS[1], ARGV[5])
                live = 'LIVE'
              end
            elseif ARGV[2] ~= 'COORDINATOR' and live ~= 'LIVE' then
              return 'RTS_SESSION_NOT_LIVE'
            end
            return live .. '|' .. (redis.call('HGET', KEYS[1], 'launchedOn') or '')
            """, String.class);

    private final ReactiveStringRedisTemplate redis;
    private final RtsSettings.Room room;

    public DemoSessionAccess(ReactiveStringRedisTemplate redis, RtsSettings settings) {
        this.redis = redis;
        this.room = settings.room();
        LoggerFactory.getLogger(DemoSessionAccess.class).warn("rts.auth.access=demo: #14 validate does not check "
                + "batches, enrolment or join codes (role from the token). Not for real batches.");
    }

    @Override
    public Mono<Access> check(Identity who, RoomKeys.Ids ids, Ask ask) {
        String action = ask.action();
        String view = ask.view();
        String role = who.coordinator() ? AuthStore.COORDINATOR : AuthStore.PARTICIPANT;
        if (AuthStore.STAGE.equals(view) && !who.coordinator()) {
            return Mono.error(new RtsError("RTS_FORBIDDEN", "Stage View is for coordinators"));
        }
        String rk = ids.roomKey();
        return redis.execute(CHECK, List.of("rts:{" + rk + "}:link", RedisSessionStore.room(rk)),
                List.of(action, role, who.userId(), Long.toString(System.currentTimeMillis()),
                        Long.toString(room.ttl().toMillis())))
                .next()
                .flatMap(r -> {
                    if (r.startsWith("RTS_")) {
                        return Mono.error(new RtsError(r, message(r)));
                    }
                    String[] p = r.split("\\|", -1);
                    return Mono.just(new Access(role, p[0], p[1].isEmpty() ? null : Long.valueOf(p[1])));
                });
    }

    private static String message(String code) {
        return switch (code) {
            case "RTS_RUN_ENDED" -> "This live interaction has ended";
            case "RTS_FORBIDDEN" -> "Only the batch coordinator can launch";
            default -> "This live interaction hasn't started yet";
        };
    }
}
