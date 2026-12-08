package com.igot.cb.rtsapi.integration;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Program reads for LAUNCH / JOIN (#14 validate), cached on this pod for rtsapi.content-service.access-cache-ttl
 * (default 5 min), so content-service is not called on every join. Only the compact view (ProgramView.compact: creators,
 * batchSettings, offline sessions) is kept. A change to batchSettings or sessions reaches LAUNCH / JOIN within the TTL.
 * The question-group APIs keep reading content-service directly (they need the current sessionResources).
 * Not-found and errors are not cached. At most MAX_ENTRIES programs: beyond that, expired entries are dropped first,
 * then the cache is cleared (it only ever saves calls).
 */
@Component(CachedProgramClient.BEAN)
public class CachedProgramClient implements ProgramClient {

    public static final String BEAN = "cachedProgramClient";
    static final int MAX_ENTRIES = 1000;
    private static final Logger log = LoggerFactory.getLogger(CachedProgramClient.class);

    private record Entry(ProgramView program, long expiresAt) {
    }

    private final ProgramClient source;
    private final long ttlMillis;
    private final Clock clock;
    private final Map<String, Entry> entries = new ConcurrentHashMap<>();

    @Autowired
    public CachedProgramClient(ContentServiceProgramClient source,
            @Value("${rtsapi.content-service.access-cache-ttl:5m}") String ttl) {
        this(source, DurationStyle.detectAndParse(ttl), Clock.systemUTC());
    }

    /** With any source and clock, for tests. ttl 0 = no caching. */
    CachedProgramClient(ProgramClient source, Duration ttl, Clock clock) {
        this.source = source;
        this.ttlMillis = ttl.toMillis();
        this.clock = clock;
    }

    @Override
    public Mono<ProgramView> readDraftHierarchy(String programId) {
        if (ttlMillis <= 0) {
            return source.readDraftHierarchy(programId);
        }
        long now = clock.millis();
        Entry e = entries.get(programId);
        if (e != null && e.expiresAt() > now) {
            return Mono.just(e.program());
        }
        return source.readDraftHierarchy(programId).map(ProgramView::compact).doOnNext(p -> {
            if (entries.size() >= MAX_ENTRIES) {
                entries.values().removeIf(x -> x.expiresAt() <= now);
                if (entries.size() >= MAX_ENTRIES) {
                    log.info("Program cache full ({} entries): cleared", entries.size());
                    entries.clear();
                }
            }
            entries.put(programId, new Entry(p, now + ttlMillis));
        });
    }
}
