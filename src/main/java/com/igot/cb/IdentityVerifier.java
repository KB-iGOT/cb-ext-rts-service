package com.igot.cb;

import com.igot.cb.websocket.common.RtsError;
import com.nimbusds.jwt.JWTClaimsSet;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import reactor.core.publisher.Mono;

/**
 * Who is calling #14 validate: everything comes from the caller's token (x-authenticated-user-token, set by uiproxy
 * from the portal cookie, or Kong for the app), nothing from the request body. Errors with {@link RtsError}
 * UNAUTHENTICATED.
 */
public interface IdentityVerifier {

    /**
     * coordinator: the token carries one of rts.auth.jwt.coordinator-roles. claims: all claims of the verified token
     * (read-only), for callers that need more than the three fields (the REST APIs read roles at their own claim).
     */
    record Identity(String userId, String name, boolean coordinator, Map<String, Object> claims) {

        public Identity {
            claims = claims == null ? Map.of() : claims;
        }

        public Identity(String userId, String name, boolean coordinator) {
            this(userId, name, coordinator, Map.of());
        }
    }

    Mono<Identity> verify(String authorization);

    static RtsError unauthenticated(String message) {
        return new RtsError("UNAUTHENTICATED", message);
    }

    /** "Bearer xyz" -> "xyz", or null. */
    static String bearer(String authorization) {
        if (authorization == null || !authorization.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return null;
        }
        String t = authorization.substring(7).trim();
        return t.isEmpty() ? null : t;
    }

    /**
     * The same reading for every kind of token. userId: "sub" after the last ':' (iGOT/Sunbird sub is
     * "f:&lt;keycloak id&gt;:&lt;userId&gt;"; a plain sub is used as is). name: "name", else "preferred_username", else
     * the userId. coordinator: the roles found at roleClaim (a dot path; a list, or one string of names separated by
     * commas or spaces) include one of coordinatorRoles.
     */
    static Identity fromClaims(JWTClaimsSet c, RtsSettings.Jwt cfg) {
        String sub = c.getSubject();
        if (sub == null || sub.isBlank()) {
            throw unauthenticated("Token has no subject");
        }
        String userId = sub.substring(sub.lastIndexOf(':') + 1);
        String name = text(c.getClaim("name"));
        if (name == null) {
            name = text(c.getClaim("preferred_username"));
        }
        List<String> roles = rolesAt(c.getClaims(), cfg == null ? null : cfg.roleClaim());
        List<String> pcRoles = cfg == null || cfg.coordinatorRoles() == null ? List.of() : cfg.coordinatorRoles();
        boolean coordinator = roles.stream()
                .anyMatch(r -> pcRoles.stream().anyMatch(p -> p.trim().equalsIgnoreCase(r)));
        return new Identity(userId, name == null ? userId : name, coordinator,
                Collections.unmodifiableMap(new LinkedHashMap<>(c.getClaims())));
    }

    private static String text(Object o) {
        return o instanceof String s && !s.isBlank() ? s : null;
    }

    /** The role names at a dot path of the claims (a list, or one string separated by commas or spaces). */
    static List<String> rolesAt(Map<String, Object> claims, String path) {
        if (path == null || path.isBlank()) {
            return List.of();
        }
        Object node = claims;
        for (String part : path.split("\\.")) {
            if (!(node instanceof Map<?, ?> m)) {
                return List.of();
            }
            node = m.get(part);
        }
        List<String> out = new ArrayList<>();
        if (node instanceof Collection<?> list) {
            list.forEach(r -> out.add(String.valueOf(r)));
        } else if (node instanceof String s) {
            for (String r : s.split("[,\\s]+")) {
                if (!r.isBlank()) {
                    out.add(r);
                }
            }
        }
        return out;
    }
}
