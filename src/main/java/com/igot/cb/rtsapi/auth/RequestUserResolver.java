package com.igot.cb.rtsapi.auth;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.IdentityVerifier;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Turns the x-authenticated-user-token header into a {@link RequestUser}, using the service's existing token check
 * ({@link IdentityVerifier}: RS256 signature with the realm keys, expiry, issuer). Roles are read at
 * rtsapi.role-claim. Every failure is the same 401, with no detail about why.
 */
@Component
public class RequestUserResolver {

    private static final Logger log = LoggerFactory.getLogger(RequestUserResolver.class);
    private static final int MAX_TOKEN_LENGTH = 8192;

    private final IdentityVerifier verifier;
    private final RtsApiSettings settings;
    private final boolean jwtIdentity;

    public RequestUserResolver(IdentityVerifier verifier, RtsApiSettings settings, RtsSettings rtsSettings) {
        this.verifier = verifier;
        this.settings = settings;
        this.jwtIdentity = Constants.IDENTITY_JWT.equalsIgnoreCase(rtsSettings.auth().identity());
        if (!jwtIdentity && !settings.allowDemoIdentity()) {
            log.warn("rts.auth.identity is not jwt: every /rts/v1 REST call will be refused (rtsapi.allow-demo-identity=false)");
        }
    }

    public Mono<RequestUser> resolve(String token) {
        if (!jwtIdentity && !settings.allowDemoIdentity()) {
            return Mono.error(RtsApiException.unauthorized());
        }
        if (token == null || token.isBlank() || token.length() > MAX_TOKEN_LENGTH) {
            return Mono.error(RtsApiException.unauthorized());
        }
        String raw = IdentityVerifier.bearer(token);
        String plain = raw != null ? raw : token.trim();
        String bearer = Constants.BEARER_PREFIX + plain;
        return Mono.defer(() -> verifier.verify(bearer))
                .switchIfEmpty(Mono.error(RtsApiException::unauthorized))
                .map(id -> new RequestUser(id.userId(), id.name(),
                        List.copyOf(IdentityVerifier.rolesAt(id.claims(), settings.roleClaim())), plain))
                .onErrorMap(e -> !(e instanceof RtsApiException), e -> RtsApiException.unauthorized());
    }
}
