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
     * claims: all claims of the verified token (read-only), for callers that need more than userId and name (roles are
     * read at rtsapi.role-claim). Whether the caller is a coordinator is decided by the #14 checks (RtsSessionService), never
     * by the token alone.
     */
    record Identity(String userId, String name, Map<String, Object> claims) {

        public Identity {
            claims = claims == null ? Map.of() : claims;
        }

        public Identity(String userId, String name) {
            this(userId, name, Map.of());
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
     * the userId.
     */
    static Identity fromClaims(JWTClaimsSet c) {
        String sub = c.getSubject();
        if (sub == null || sub.isBlank()) {
            throw unauthenticated("Token has no subject");
        }
        String userId = sub.substring(sub.lastIndexOf(':') + 1);
        String name = text(c.getClaim("name"));
        if (name == null) {
            name = text(c.getClaim("preferred_username"));
        }
        return new Identity(userId, name == null ? userId : name,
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
