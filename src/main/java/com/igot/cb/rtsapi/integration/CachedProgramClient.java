package com.igot.cb.rtsapi.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.redis.ContentCacheRedis;
import com.igot.cb.redis.RedisKeys;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Program and session content for Read, Search, LAUNCH / JOIN (#14 validate), reports and linked interactions, read
 * from the common content cache Redis ({@link ContentCacheRedis}) first: key = the content id, value = the content as
 * JSON, the same key content-service fills on its content read (Live / Unlisted content, content.cache.ttl) and the
 * publish job clears on publish; cb-ext reads it the same way. When the key is absent (draft, never read, expired) the
 * content is read from content-service, which stores it there itself when it is Live. RTS never writes this key, so
 * the shared value stays the full content in content-service's format. A Redis error or unreadable value never fails
 * the call: the content is read from content-service. Create / edit / delete / copy read content-service directly.
 */
@Component(CachedProgramClient.BEAN)
public class CachedProgramClient implements ProgramClient, ContentReader {

    public static final String BEAN = "cachedProgramClient";
    private static final Logger log = LoggerFactory.getLogger(CachedProgramClient.class);

    private final ContentReader contentService;
    private final ObjectMapper objectMapper;
    private final ReactiveStringRedisTemplate redis;

    @Autowired
    public CachedProgramClient(ContentServiceProgramClient contentService, ObjectMapper objectMapper,
            ContentCacheRedis contentCacheRedis) {
        this(contentService, objectMapper, contentCacheRedis.template());
    }

    /** With any source and Redis, for tests. */
    CachedProgramClient(ContentReader contentService, ObjectMapper objectMapper, ReactiveStringRedisTemplate redis) {
        this.contentService = contentService;
        this.objectMapper = objectMapper;
        this.redis = redis;
    }

    @Override
    public Mono<ProgramView> readProgram(String programId, String sessionId) {
        return ContentRead.readProgram(this, objectMapper, programId, sessionId);
    }

    @Override
    public Mono<JsonNode> readProgramContent(String programId) {
        return cached(programId, () -> contentService.readProgramContent(programId));
    }

    @Override
    public Mono<JsonNode> readSessionContent(String sessionId) {
        return cached(sessionId, () -> contentService.readSessionContent(sessionId));
    }

    private Mono<JsonNode> cached(String contentId, Supplier<Mono<JsonNode>> readFromContentService) {
        return fromRedis(RedisKeys.content(contentId)).switchIfEmpty(Mono.defer(readFromContentService));
    }

    /** The content stored by content-service; empty when absent, unreadable or Redis fails. */
    private Mono<JsonNode> fromRedis(String key) {
        return Mono.defer(() -> redis.opsForValue().get(key))
                .flatMap(json -> Mono.fromCallable(() -> objectMapper.readTree(json)))
                .filter(JsonNode::isObject)
                .onErrorResume(e -> {
                    log.warn("Content cache read failed: key={} error={}", key, e.toString());
                    return Mono.empty();
                });
    }
}
