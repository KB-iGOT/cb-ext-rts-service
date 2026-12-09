package com.igot.cb.websocket.auth;

import com.igot.cb.IdentityVerifier;
import com.igot.cb.IdentityVerifier.Identity;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.service.LaunchService;
import com.igot.cb.rtsapi.service.LaunchService.Launched;
import com.igot.cb.rtsapi.service.LaunchService.Target;
import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.websocket.store.RoomKeys;
import java.time.Instant;
import java.util.List;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * rts.auth.access=cassandra: the real #14 checks, against the RTS tables, course_batch, user_enrolments(_v2) and cb-ext's
 * program coordinators (see {@link LaunchService}). Roles are read from the token at rtsapi.role-claim, as the REST
 * APIs do. REST errors become {@link RtsError} with the same code.
 */
@Component
@ConditionalOnProperty(name = "rts.auth.access", havingValue = "cassandra")
public class CassandraSessionAccess implements SessionAccess {

    private final LaunchService launches;
    private final RtsApiSettings settings;

    public CassandraSessionAccess(LaunchService launches, RtsApiSettings settings) {
        this.launches = launches;
        this.settings = settings;
    }

    @Override
    public Mono<Access> check(Identity who, RoomKeys.Ids ids, Ask ask) {
        String bearer = IdentityVerifier.bearer(ask.token());
        RequestUser user = new RequestUser(who.userId(), who.name(),
                List.copyOf(IdentityVerifier.rolesAt(who.claims(), settings.roleClaim())), bearer);
        Target t = new Target(ids.programId(), ids.batchId(), ids.sessionId(), ids.groupId());
        Mono<Launched> result = AuthStore.LAUNCH.equals(ask.action())
                ? launches.launch(user, t)
                : launches.join(user, t, ask.rtsCode(), AuthStore.STAGE.equals(ask.view()));
        return result.map(CassandraSessionAccess::toAccess)
                .onErrorMap(RtsApiException.class, e -> new RtsError(e.code(), e.getMessage()));
    }

    private static Access toAccess(Launched l) {
        return new Access(l.role(), l.liveStatus(), millis(l.launchedOn()), l.rtsCode(), millis(l.updatedOn()),
                l.title() == null || l.title().isEmpty() ? null : l.title());
    }

    private static Long millis(Instant i) {
        return i == null ? null : i.toEpochMilli();
    }
}
