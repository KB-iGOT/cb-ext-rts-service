package com.igot.cb.rtsapi.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * The day of an offline session in a batch: startDate of its entry in the batch's batch_attributes.sessionDetails_v2
 * ("yyyy-MM-dd", a day in {@link Constants#BATCH_ZONE}). A live interaction is launched on that day only. No entry, no
 * date or an unreadable one: no day (not restricted, logged).
 */
@Component
public class SessionSchedule {

    private static final Logger log = LoggerFactory.getLogger(SessionSchedule.class);

    private final BatchRepositoryImpl batches;
    private final ObjectMapper mapper;
    private final Clock clock;
    /** Longest a launch's Redis key lives when neither the session's day nor the batch's last day is known. */
    private final Duration launchTtlMax;

    @Autowired
    public SessionSchedule(BatchRepositoryImpl batches, ObjectMapper mapper,
            @Value("${rtsapi.launch.redis-ttl-max:7d}") String launchTtlMax) {
        this(batches, mapper, Clock.system(Constants.BATCH_ZONE), DurationStyle.detectAndParse(launchTtlMax));
    }

    public SessionSchedule(BatchRepositoryImpl batches, ObjectMapper mapper, Clock clock) {
        this(batches, mapper, clock, Duration.ofDays(7));
    }

    public SessionSchedule(BatchRepositoryImpl batches, ObjectMapper mapper, Clock clock, Duration launchTtlMax) {
        this.batches = batches;
        this.mapper = mapper;
        this.clock = clock;
        this.launchTtlMax = launchTtlMax;
    }

    /**
     * How long a launch's Redis key lives: {@link Constants#LAUNCH_KEY_TTL} (24h) when the session's day is known
     * (launch is refused after that day, so the key outlives every LAUNCH that could follow); else until
     * {@link Constants#LAUNCH_KEY_GRACE} after the end of the batch's last day (never less than the grace); else
     * rtsapi.launch.redis-ttl-max.
     */
    public Duration launchTtl(Optional<LocalDate> sessionDay, LocalDate batchEnd) {
        if (sessionDay.isPresent()) {
            return Constants.LAUNCH_KEY_TTL;
        }
        if (batchEnd == null) {
            return launchTtlMax;
        }
        Instant until = batchEnd.plusDays(1).atStartOfDay(Constants.BATCH_ZONE).toInstant()
                .plus(Constants.LAUNCH_KEY_GRACE);
        Duration ttl = Duration.between(clock.instant(), until);
        return ttl.compareTo(Constants.LAUNCH_KEY_GRACE) < 0 ? Constants.LAUNCH_KEY_GRACE : ttl;
    }

    /** Today in {@link Constants#BATCH_ZONE}. */
    public LocalDate today() {
        return LocalDate.now(clock);
    }

    /** The session's day in this batch; empty Optional when it isn't known. Errors: those of the batch read. */
    public Mono<Optional<LocalDate>> day(String programId, String batchId, String sessionId) {
        return batches.findBatchAttributes(programId, batchId)
                .map(json -> dayIn(json, batchId, sessionId))
                .defaultIfEmpty(Optional.empty());
    }

    private Optional<LocalDate> dayIn(String json, String batchId, String sessionId) {
        JsonNode sessions = parse(json, batchId).path(Constants.BATCH_SESSION_DETAILS_V2);
        if (!sessions.isArray()) {
            return Optional.empty();
        }
        int seen = 0;
        for (JsonNode session : sessions) {
            if (seen++ >= Constants.MAX_METADATA_ENTRIES) {
                break;
            }
            if (sessionId.equals(session.path(Constants.KEY_SESSION_ID).asText(null))) {
                return parseDay(session.path(Constants.BATCH_SESSION_START_DATE).asText(""), batchId, sessionId);
            }
        }
        return Optional.empty();
    }

    private static Optional<LocalDate> parseDay(String text, String batchId, String sessionId) {
        if (text.isBlank()) {
            return Optional.empty();
        }
        try {
            return Optional.of(LocalDate.parse(text.strip()));
        } catch (DateTimeParseException e) {
            log.warn("Session {} of batch {}: startDate '{}' unreadable, launch not restricted by day", sessionId,
                    batchId, text);
            return Optional.empty();
        }
    }

    /** batch_attributes as JSON; too large or unreadable = no entries (logged), never an error. */
    private JsonNode parse(String json, String batchId) {
        if (json.length() > Constants.MAX_BATCH_ATTRIBUTES_CHARS) {
            log.warn("batch_attributes of batch {} too large to read ({} chars)", batchId, json.length());
            return mapper.missingNode();
        }
        try {
            return mapper.readTree(json);
        } catch (JsonProcessingException e) {
            log.warn("batch_attributes of batch {} unreadable: {}", batchId, e.getOriginalMessage());
            return mapper.missingNode();
        }
    }
}
