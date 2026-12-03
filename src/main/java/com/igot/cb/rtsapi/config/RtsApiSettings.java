package com.igot.cb.rtsapi.config;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings of the RTS REST APIs (rtsapi.* in application.properties). The WebSocket keeps its own rts.* settings.
 *
 * <p>roleClaim: where iGOT tokens keep the user's roles (cb-ext reads "user_roles"). contentCreatorRoles: any of these
 * roles, together with being a creator of the program, makes the caller a Content Creator of that program.
 * allowDemoIdentity: false refuses every REST call when rts.auth.identity is not "jwt" (the demo identity trusts
 * unsigned tokens and must never protect these APIs outside a laptop).
 */
@ConfigurationProperties(prefix = "rtsapi")
public record RtsApiSettings(String roleClaim, List<String> contentCreatorRoles, boolean allowDemoIdentity,
        Cassandra cassandra, ContentService contentService, Elasticsearch elasticsearch, Limits limits,
        RateLimit rateLimit, Images images) {

    /** contactPoints: host:port list. requestTimeout: per query. */
    public record Cassandra(List<String> contactPoints, String localDatacenter, String keyspace, String username,
            String password, Duration requestTimeout) {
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

    /** writesPerMinute: create / edit / delete calls per user per minute (Redis counter); 0 = off. */
    public record RateLimit(int writesPerMinute) {
    }

    /**
     * Question and option image URLs (from the existing S3 upload). allowedUrlPrefixes: when not empty, a URL must start
     * with one of them (e.g. the bucket URL); https is always required. The server never fetches these URLs.
     */
    public record Images(List<String> allowedUrlPrefixes, int maxUrlLength) {

        public Images {
            allowedUrlPrefixes = allowedUrlPrefixes == null ? List.of()
                    : allowedUrlPrefixes.stream().map(String::trim).filter(p -> !p.isEmpty()).toList();
        }
    }
}
