package com.igot.cb.websocket.auth;

import com.igot.cb.RtsSettings;
import com.igot.cb.websocket.auth.AuthStore.Pass;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * One-time passes (Tech Design 4.4): who a socket is (user, name, role, view, room), decided by #14 validate. A pass
 * lives rts.auth.pass-ttl and is removed when used. Every connection, the first one or a reconnect, opens with a new
 * pass from #14.
 */
@Component
public class JoinPasses {

    private final AuthStore store;
    private final RtsSettings.Auth auth;
    private final SecureRandom random = new SecureRandom();

    public JoinPasses(AuthStore store, RtsSettings settings) {
        this.store = store;
        this.auth = settings.auth();
    }

    /** A new single-use pass (128 random bits); returns its value. */
    Mono<String> issue(Pass p) {
        byte[] b = new byte[16];
        random.nextBytes(b);
        String id = Base64.getUrlEncoder().withoutPadding().encodeToString(b);
        return store.putPass(id, p, auth.passTtl()).thenReturn(id);
    }

    /** The pass, used up; empty if unknown, used or expired. */
    public Mono<Pass> take(String id) {
        return id == null || id.isBlank() || id.length() > 64 ? Mono.empty() : store.takePass(id);
    }

    Duration passTtl() {
        return auth.passTtl();
    }

    public boolean enabled() {
        return auth.passes();
    }
}
