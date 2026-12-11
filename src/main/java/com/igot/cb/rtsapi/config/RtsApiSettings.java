package com.igot.cb.rtsapi.config;

import com.igot.cb.rtsapi.common.Constants;
import java.time.Duration;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

/**
 * Settings of the RTS REST APIs (rtsapi.* in application.properties). The WebSocket keeps its own rts.* settings.
 *
 * <p>roleClaim: where iGOT tokens keep the user's roles (cb-ext reads "user_roles"). contentCreatorRoles: any of these
 * roles, together with being a creator of the program, makes the caller a Content Creator of that program.
 * allowDemoIdentity: false refuses every REST call when rts.auth.identity is not "jwt" (the demo identity trusts
 * unsigned tokens and must never protect these APIs outside a laptop). timestampFormat: the createdOn / updatedOn
 * format of the responses (default yyyy-MM-dd'T'HH:mm:ss.SSS'Z', UTC).
 */
@ConfigurationProperties(prefix = "rtsapi")
public record RtsApiSettings(String roleClaim, List<String> contentCreatorRoles, boolean allowDemoIdentity,
        Cassandra cassandra, ContentService contentService, Elasticsearch elasticsearch, Limits limits,
        RateLimit rateLimit, Images images, String timestampFormat, Search search, Coordination coordination) {

    /** timestampFormat: createdOn / updatedOn in responses (UTC); checked at start-up. */
    @ConstructorBinding
    public RtsApiSettings {
        timestampFormat = timestampFormat == null || timestampFormat.isBlank() ? Constants.DEFAULT_TIMESTAMP_FORMAT
                : timestampFormat;
        DateTimeFormatter.ofPattern(timestampFormat);
        search = search == null ? new Search(0, 0, 0) : search;
        coordination = coordination == null ? new Coordination(null, null, null, null, null, 0) : coordination;
    }

    /** Without coordination settings (all defaults). */
    public RtsApiSettings(String roleClaim, List<String> contentCreatorRoles, boolean allowDemoIdentity,
            Cassandra cassandra, ContentService contentService, Elasticsearch elasticsearch, Limits limits,
            RateLimit rateLimit, Images images, String timestampFormat, Search search) {
        this(roleClaim, contentCreatorRoles, allowDemoIdentity, cassandra, contentService, elasticsearch, limits,
                rateLimit, images, timestampFormat, search, null);
    }

    /**
     * Program Coordinators and trainers (NLT / SLT / SMT) on batch interactions. roles: token roles that may act as one
     * (each caller must also be an active coordinator of the program in cb-ext). cbExtBaseUrl + coordinatorsPath: cb-ext's
     * GET /v1/program/{id}/coordinators. cacheTtl: how long a program's coordinators are kept in Redis.
     * maxResourcesPerBatchSession: interactions a batch may add to one session.
     */
    public record Coordination(List<String> roles, String cbExtBaseUrl, String coordinatorsPath, Duration timeout,
            Duration cacheTtl, int maxResourcesPerBatchSession) {

        public Coordination {
            roles = roles == null || roles.isEmpty() ? Constants.DEFAULT_COORDINATOR_ROLES : List.copyOf(roles);
            cbExtBaseUrl = cbExtBaseUrl == null || cbExtBaseUrl.isBlank() ? Constants.DEFAULT_CB_EXT_BASE_URL
                    : cbExtBaseUrl;
            coordinatorsPath = coordinatorsPath == null || coordinatorsPath.isBlank()
                    ? Constants.DEFAULT_COORDINATORS_PATH : coordinatorsPath;
            timeout = timeout == null ? Duration.ofSeconds(Constants.DEFAULT_CB_EXT_TIMEOUT_SECONDS) : timeout;
            cacheTtl = cacheTtl == null ? Duration.ofMinutes(Constants.DEFAULT_COORDINATOR_CACHE_MINUTES) : cacheTtl;
            maxResourcesPerBatchSession = maxResourcesPerBatchSession <= 0
                    ? Constants.DEFAULT_MAX_RESOURCES_PER_BATCH_SESSION : maxResourcesPerBatchSession;
        }
    }

    /**
     * #6 library search paging. defaultLimit / maxLimit: items per page when not sent / at most. maxResultWindow:
     * (page + 1) x limit at most (Elasticsearch index.max_result_window, 10000 by default). 0 = the default value.
     */
    public record Search(int defaultLimit, int maxLimit, int maxResultWindow) {

        public Search {
            defaultLimit = defaultLimit <= 0 ? Constants.DEFAULT_SEARCH_LIMIT : defaultLimit;
            maxLimit = maxLimit <= 0 ? Constants.DEFAULT_SEARCH_MAX_LIMIT : maxLimit;
            maxResultWindow = maxResultWindow <= 0 ? Constants.DEFAULT_SEARCH_MAX_RESULT_WINDOW : maxResultWindow;
            if (defaultLimit > maxLimit) {
                throw new IllegalArgumentException(
                        String.format(Constants.MSG_SEARCH_LIMITS_INVALID, defaultLimit, maxLimit));
            }
        }
    }

    /**
     * contactPoints: host:port list. requestTimeout: per query. enrolmentTables: the enrolment tables read in order, the
     * first with a row decides (empty = Constants.DEFAULT_ENROLMENT_TABLES).
     */
    public record Cassandra(List<String> contactPoints, String localDatacenter, String keyspace, String username,
            String password, Duration requestTimeout, List<String> enrolmentTables) {
        public Cassandra {
            enrolmentTables = enrolmentTables == null || enrolmentTables.isEmpty()
                    ? Constants.DEFAULT_ENROLMENT_TABLES : List.copyOf(enrolmentTables);
        }
    }

    /** hierarchyPath: draft hierarchy read, "{id}" is replaced by the program id. maxResponseSize: bytes. */
    public record ContentService(String baseUrl, String hierarchyPath, Duration timeout, int maxResponseSize) {
    }

    /** index: the alias the library reads and writes (rts_question_group -> rts_question_group_v1). */
    public record Elasticsearch(String baseUrl, String index, String username, String password, Duration timeout,
            int retries) {
    }

    /**
     * Question group rules (technical design, section 7 "Limits"). maxCharsByType: upper limit of maxChars per
     * free-text type, also the default when maxChars is not sent. maxResourcesPerSession: entries allowed in a
     * session's sessionResources.
     */
    public record Limits(int maxTitleLength, int maxDescriptionLength, int maxQuestions, int maxQuestionLength,
            int minOptions, int maxOptions, int maxOptionLength, Map<String, Integer> maxCharsByType,
            int maxResourcesPerSession, int maxRequestBytes, int maxJsonDepth) {
    }

    /**
     * Per-user limits, counted in Redis. writesPerMinute: write calls (create / edit / delete) allowed per window, 0 = off
     * (the name is kept for compatibility; it counts per window). window: counting window. keyTtl: expiry of a window's
     * Redis key, must be longer than window. redisTimeout: wait for Redis before the check is skipped.
     * validatePerMinute: #14 validate (LAUNCH / JOIN) calls per window, 0 = off. wrongCodeAttempts / wrongCodeLockout:
     * after this many wrong join codes for one room, the learner is refused for the lockout (0 attempts = off).
     * reportReadsPerMinute: report calls (Reports tab, who responded, CSV) per user per window, 0 = off; each reads a
     * whole run's answers from Cassandra.
     */
    public record RateLimit(int writesPerMinute, Duration window, Duration keyTtl, Duration redisTimeout,
            Integer validatePerMinute, Integer wrongCodeAttempts, Duration wrongCodeLockout,
            Integer reportReadsPerMinute) {

        @ConstructorBinding
        public RateLimit {
            window = window == null ? Duration.ofMinutes(1) : window;
            keyTtl = keyTtl == null ? Duration.ofMinutes(2) : keyTtl;
            redisTimeout = redisTimeout == null ? Duration.ofSeconds(1) : redisTimeout;
            validatePerMinute = validatePerMinute == null ? DEFAULT_VALIDATE_PER_MINUTE : validatePerMinute;
            wrongCodeAttempts = wrongCodeAttempts == null ? DEFAULT_WRONG_CODE_ATTEMPTS : wrongCodeAttempts;
            wrongCodeLockout = wrongCodeLockout == null ? DEFAULT_WRONG_CODE_LOCKOUT : wrongCodeLockout;
            reportReadsPerMinute = reportReadsPerMinute == null ? DEFAULT_REPORT_READS_PER_MINUTE
                    : reportReadsPerMinute;
            if (window.isZero() || window.isNegative() || keyTtl.compareTo(window) <= 0) {
                throw new IllegalArgumentException(
                        "rtsapi.rate-limit.key-ttl (" + keyTtl + ") must be longer than rtsapi.rate-limit.window (" + window + ")");
            }
        }

        public static final int DEFAULT_VALIDATE_PER_MINUTE = 30;
        public static final int DEFAULT_WRONG_CODE_ATTEMPTS = 5;
        public static final Duration DEFAULT_WRONG_CODE_LOCKOUT = Duration.ofMinutes(10);
        public static final int DEFAULT_REPORT_READS_PER_MINUTE = 30;

        /** The given limits; default report reads limit. */
        public RateLimit(int writesPerMinute, Duration window, Duration keyTtl, Duration redisTimeout,
                Integer validatePerMinute, Integer wrongCodeAttempts, Duration wrongCodeLockout) {
            this(writesPerMinute, window, keyTtl, redisTimeout, validatePerMinute, wrongCodeAttempts, wrongCodeLockout,
                    null);
        }

        /** Write limit with the given window, key TTL and Redis timeout; default validate and wrong-code limits. */
        public RateLimit(int writesPerMinute, Duration window, Duration keyTtl, Duration redisTimeout) {
            this(writesPerMinute, window, keyTtl, redisTimeout, null, null, null, null);
        }

        /** Default window (1 min), key TTL (2 min), Redis timeout (1 s) and validate / wrong-code limits. */
        public RateLimit(int writesPerMinute) {
            this(writesPerMinute, null, null, null);
        }
    }

    /**
     * Question and option image URLs (from the existing upload). allowedDomains: the URL's host must be one of these or a
     * subdomain of one (e.g. "karmayogibharat.net" allows portal.dev.karmayogibharat.net); empty = no image URL is
     * allowed. https is always required. The server never fetches these URLs.
     */
    public record Images(List<String> allowedDomains, int maxUrlLength) {

        public Images {
            allowedDomains = allowedDomains == null ? List.of()
                    : allowedDomains.stream().map(d -> d.trim().toLowerCase(Locale.ROOT))
                            .map(d -> d.startsWith(Constants.DOT) ? d.substring(1) : d).filter(d -> !d.isEmpty()).toList();
        }
    }
}
