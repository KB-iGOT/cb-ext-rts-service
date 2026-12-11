package com.igot.cb;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * Keycloak-style RS256 access tokens for tests, signed with a test realm key. A test points the service at that key
 * with rts.auth.jwt.public-key = {@link #PUBLIC_KEY}, so tokens go through the real {@link JwtIdentityVerifier}.
 */
public final class TestTokens {

    private static final KeyPair REALM = generate();

    /** The test realm's public key, base64 (as Keycloak shows it). */
    public static final String PUBLIC_KEY = Base64.getEncoder().encodeToString(REALM.getPublic().getEncoded());

    /** Role a coordinator's token carries at realm_access.roles. */
    public static final String COORDINATOR_ROLE = "PROGRAM_COORDINATOR";

    private TestTokens() {
    }

    /** A token valid for 10 minutes; sub "f:kc-1:&lt;userId&gt;" as iGOT has it. */
    public static String token(String userId, String name, boolean coordinator) {
        try {
            JWTClaimsSet claims = new JWTClaimsSet.Builder().subject("f:kc-1:" + userId).claim("name", name)
                    .claim("realm_access", Map.of("roles", coordinator ? List.of(COORDINATOR_ROLE) : List.of()))
                    .expirationTime(new Date(System.currentTimeMillis() + 600_000)).build();
            SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).build(), claims);
            jwt.sign(new RSASSASigner(REALM.getPrivate()));
            return jwt.serialize();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static KeyPair generate() {
        try {
            KeyPairGenerator g = KeyPairGenerator.getInstance("RSA");
            g.initialize(2048);
            return g.generateKeyPair();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
