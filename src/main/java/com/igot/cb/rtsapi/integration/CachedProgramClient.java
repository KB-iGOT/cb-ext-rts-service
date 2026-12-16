package com.igot.cb.rtsapi.integration;

import com.igot.cb.rtsapi.common.Constants;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Program reads for LAUNCH / JOIN (#14 validate), reports and linked interactions, cached on this pod so
 * content-service is not called on every join: the program read (creators, batchSettings, childNodes) for
 * rtsapi.content-service.access-cache-ttl (default 5 min) and each session read (sessionResources) for
 * rtsapi.content-service.session-cache-ttl (default 1 min), each by its id. A change reaches these APIs within the TTL.
 * The question-group APIs keep reading content-service directly (they need the current sessionResources).
 * Not-found and errors are not cached. At most MAX_ENTRIES entries per cache: beyond that, expired entries are dropped
 * first, then the cache is cleared (it only ever saves calls).
 */
@Component(CachedProgramClient.BEAN)
public class CachedProgramClient implements ProgramClient, ContentReader {

    public static final String BEAN = "cachedProgramClient";
    static final int MAX_ENTRIES = 1000;
    private static final Logger log = LoggerFactory.getLogger(CachedProgramClient.class);

    private final ContentReader contentService;
    private final ObjectMapper objectMapper;
    private final Cache programCache;
    private final Cache sessionCache;

    @Autowired
    public CachedProgramClient(ContentServiceProgramClient contentService, ObjectMapper objectMapper,
            @Value("${rtsapi.content-service.access-cache-ttl:5m}") String programTtl,
            @Value("${rtsapi.content-service.session-cache-ttl:1m}") String sessionTtl) {
        this(contentService, objectMapper, DurationStyle.detectAndParse(programTtl),
                DurationStyle.detectAndParse(sessionTtl),
                Clock.systemUTC());
    }

    /** With any source and clock, for tests. A ttl of 0 = no caching. */
    CachedProgramClient(ContentReader contentService, ObjectMapper objectMapper, Duration programTtl,
            Duration sessionTtl, Clock clock) {
        this.contentService = contentService;
        this.objectMapper = objectMapper;
        this.programCache = new Cache(Constants.CACHE_NAME_PROGRAM, programTtl.toMillis(), clock);
        this.sessionCache = new Cache(Constants.CACHE_NAME_SESSION, sessionTtl.toMillis(), clock);
    }

    @Override
    public Mono<ProgramView> readProgram(String programId, String sessionId) {
        return ContentRead.readProgram(this, objectMapper, programId, sessionId);
    }

    @Override
    public Mono<JsonNode> readProgramContent(String programId) {
        return programCache.get(programId, () -> contentService.readProgramContent(programId));
    }

    @Override
    public Mono<JsonNode> readSessionContent(String sessionId) {
        return sessionCache.get(sessionId, () -> contentService.readSessionContent(sessionId));
    }

    /** One id -> content cache with its own TTL. */
    private static final class Cache {

        private record CachedContent(JsonNode content, long expiresAt) {
        }

        private final String name;
        private final long ttlMillis;
        private final Clock clock;
        private final Map<String, CachedContent> entries = new ConcurrentHashMap<>();

        Cache(String name, long ttlMillis, Clock clock) {
            this.name = name;
            this.ttlMillis = ttlMillis;
            this.clock = clock;
        }

        Mono<JsonNode> get(String contentId, Supplier<Mono<JsonNode>> readFromContentService) {
            if (ttlMillis <= 0) {
                return Mono.defer(readFromContentService);
            }
            return Mono.defer(() -> {
                long now = clock.millis();
                CachedContent cached = entries.get(contentId);
                if (cached != null && cached.expiresAt() > now) {
                    return Mono.just(cached.content());
                }
                return readFromContentService.get().doOnNext(content -> put(contentId, content, now));
            });
        }

        private void put(String contentId, JsonNode content, long now) {
            if (entries.size() >= MAX_ENTRIES) {
                entries.values().removeIf(cached -> cached.expiresAt() <= now);
                if (entries.size() >= MAX_ENTRIES) {
                    log.info("Content cache {} full ({} entries): cleared", name, entries.size());
                    entries.clear();
                }
            }
            entries.put(contentId, new CachedContent(content, now + ttlMillis));
        }
    }
}
