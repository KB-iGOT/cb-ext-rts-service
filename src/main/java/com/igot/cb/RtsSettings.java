package com.igot.cb;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

/** All rts.* settings from application.properties. Survey state is always in Redis, shared by all pods. */
@ConfigurationProperties(prefix = "rts")
public record RtsSettings(Ws ws, Room room, Stats stats, Pod pod, Auth auth, Kafka kafka) {

    /** The bound constructor (the record has a second one, below). */
    @ConstructorBinding
    public RtsSettings {
    }

    /** Without Kafka settings: kept for callers built before rts.kafka existed (the rtsapi tests). */
    public RtsSettings(Ws ws, Room room, Stats stats, Pod pod, Auth auth) {
        this(ws, room, stats, pod, auth, null);
    }

    public record Ws(String path, int maxFramePayload, Duration pingInterval, Duration idleTimeout, int sendQueue,
            boolean logConnections) {
    }

    /**
     * startOnPcJoin: the PC connecting starts the session (default false: the room waits in WAITING, the lobby, until
     * START_SESSION). lateAnswerGrace: SUBMIT_ANSWER is still accepted this long after endsAt (network delay); the
     * server runs no question timer, the PC's screen closes the question at 0 (STOP_ANSWERS reason TIMER).
     */
    public record Room(int maxParticipants, Duration pcWaitTimeout, Duration liveStatsInterval,
            Duration deliveryReportDelay, int maxTextChars, boolean startOnPcJoin, Duration ttl,
            Duration ttlAfterEnd, Duration lateAnswerGrace) {
    }

    /**
     * heartbeat: how often this pod tells Redis it is alive and checks for dead pods and paused surveys whose PC wait
     * ran out. deadAfter: a pod with no heartbeat for this long is treated as crashed and its sockets are cleaned up.
     */
    public record Pod(Duration heartbeat, Duration deadAfter) {
    }

    /**
     * mode: pass (a socket opens only with a one-time pass from #14 validate) or dev (identity and room ids from the
     * URL, no checks: local and load tests only). identity: how #14 checks the caller's token
     * (x-authenticated-user-token): jwt (Keycloak access token) or demo (unsigned demo token, laptop demo only).
     * passTtl: life of a pass. access: how #14 decides the role and the session's live status: demo (role from the
     * token, live status in Redis; until the Cassandra checks of the REST module are built). wsUrl: returned to the
     * client. allowedOrigins: browser origins allowed to open the socket (empty: any).
     */
    public record Auth(String mode, String identity, Jwt jwt, Duration passTtl, String access, String wsUrl,
            List<String> allowedOrigins) {

        /** The bound constructor (the record has a second one, below). */
        @ConstructorBinding
        public Auth {
        }

        /**
         * The pre-#14 shape (adminKey, devClaimCoordinator: both gone with POST /rts/v1/join, ignored here), kept for
         * the rtsapi tests that build settings this way. access defaults to demo, wsUrl to /rts/ws.
         */
        public Auth(String mode, String identity, Jwt jwt, Duration passTtl, String adminKey,
                boolean devClaimCoordinator, List<String> allowedOrigins) {
            this(mode, identity, jwt, passTtl, "demo", "/rts/ws", allowedOrigins);
        }

        public boolean passes() {
            return !"dev".equalsIgnoreCase(mode);
        }
    }

    /**
     * Where the Keycloak realm's public key comes from, first found wins:
     * keysDir: a folder with one key file per realm key, named by its kid (accesstoken.publickey.basepath=/keys/, as
     * every iGOT service has it; the token's kid picks the key); publicKey: one key (base64, as Keycloak shows it);
     * jwksUri: the realm's certs URL. issuer: expected iss; if empty, ssoUrl + "realms/" + ssoRealm (sso.url and
     * sso.realm, as the other iGOT services check it); if those are empty too, not checked. roleClaim: where the
     * token keeps the user's roles, as a dot path (e.g. realm_access.roles); coordinatorRoles: any of these makes the
     * user a coordinator (PC).
     */
    public record Jwt(String keysDir, String publicKey, String jwksUri, String issuer, String ssoUrl, String ssoRealm,
            String roleClaim, List<String> coordinatorRoles) {

        /** The iss a token must carry, or null when not checked. */
        public String expectedIssuer() {
            if (issuer != null && !issuer.isBlank()) {
                return issuer.trim();
            }
            if (ssoUrl == null || ssoUrl.isBlank() || ssoRealm == null || ssoRealm.isBlank()) {
                return null;
            }
            String base = ssoUrl.trim();
            return (base.endsWith("/") ? base : base + "/") + "realms/" + ssoRealm.trim();
        }
    }

    /**
     * Events to Kafka (Tech Design 4.6.1): one RTS_QUESTION_RESPONSES per closed question and one RTS_SESSION_ENDED,
     * key programId|batchId|sessionId|groupId. enabled=false: events are only logged (local runs without Kafka).
     * retryAfter: an event not acknowledged for this long is re-sent by the outbox loop on any pod.
     */
    public record Kafka(boolean enabled, String topic, Duration retryAfter) {
    }

    /** logInterval: window for the per-second rates in /stats. logEnabled: also print a STATS line each window. */
    public record Stats(Duration logInterval, boolean logEnabled) {
    }
}
