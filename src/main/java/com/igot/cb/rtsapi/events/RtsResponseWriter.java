package com.igot.cb.rtsapi.events;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.ResponseConsumerSettings;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Writes one rts.response event to Cassandra (Tech Design 4.6.1). Every write uses the table's full primary key, so
 * the same event written twice (Kafka redelivery, an event read again by hand, the producer re-sending) leaves the
 * same rows:
 * <ul>
 * <li>RTS_QUESTION_RESPONSES: one rts_response row per learner, partition (program_id, batch_id, session_id,
 * group_id), clustering (question_id, user_id); the learner's name (user_name), pushSeq, closedOn and closedReason on
 * every row. A question nobody
 * answered writes nothing. Rows are written one by one (in parallel), not in one batch: 200 rows with open-ended
 * answers would pass Cassandra's batch size limit.</li>
 * <li>RTS_SESSION_ENDED: the batch's rts_session_link row gets live_status ENDED, ended_on, ended_by, end_reason,
 * joined_count and responder_count (distinct learners in the response partition, counted again each time, never
 * +1). The WebSocket module also writes the end fields when the room ends (RtsSessionService.end, once, not retried);
 * this write carries the same values, plus responder_count, so the row is complete whichever comes first.</li>
 * </ul>
 * Unknown event types are skipped (a newer producer may send more). Errors: {@link BadEventException} for an event
 * that can never be written; anything else is a Cassandra failure. The consumer logs both and moves on.
 */
@Component
public class RtsResponseWriter {

    private static final Logger log = LoggerFactory.getLogger(RtsResponseWriter.class);
    private static final int TIMEUUID_VERSION = 1;

    private final CassandraOperation cassandra;
    private final ObjectMapper mapper;
    private final String keyspace;
    private final int writeConcurrency;

    public RtsResponseWriter(CassandraOperation cassandra, ObjectMapper mapper, RtsApiSettings settings,
            ResponseConsumerSettings consumer) {
        this.cassandra = cassandra;
        this.mapper = mapper;
        this.keyspace = settings.cassandra().keyspace();
        this.writeConcurrency = consumer.writeConcurrency();
    }

    /** What was written, for the log and the tests. */
    public record Outcome(String eid, String eventId, int rows) {
    }

    public Mono<Outcome> write(String json) {
        return Mono.defer(() -> {
            JsonNode e = parse(json);
            String eid = e.path(Constants.EVT_EID).asText("");
            return switch (eid) {
                case Constants.EVT_QUESTION_RESPONSES -> questionResponses(e);
                case Constants.EVT_SESSION_ENDED -> sessionEnded(e);
                default -> {
                    log.info("rts.response: event {} skipped (not handled here)", eid.isEmpty() ? "without eid" : eid);
                    yield Mono.just(new Outcome(eid, text(e, Constants.EVT_EVENT_ID), 0));
                }
            };
        });
    }

    // ---------------------------------------------------------------- RTS_QUESTION_RESPONSES

    private Mono<Outcome> questionResponses(JsonNode e) {
        Map<String, Object> partition = partition(e);
        UUID questionId = timeuuid(required(e, Constants.EVT_QUESTION_ID));
        Integer pushSeq = e.hasNonNull(Constants.EVT_PUSH_SEQ) ? e.get(Constants.EVT_PUSH_SEQ).asInt() : null;
        Instant closedOn = instant(e.get(Constants.EVT_CLOSED_ON));
        String closedReason = text(e, Constants.EVT_CLOSED_REASON);
        List<Map<String, Object>> rows = new ArrayList<>();
        for (JsonNode r : e.path(Constants.EVT_RESPONSES)) {
            String userId = text(r, Constants.EVT_USER_ID);
            JsonNode answer = r.get(Constants.EVT_ANSWER);
            if (userId == null || answer == null || answer.isNull()) {
                log.warn("rts.response: answer without user or value skipped in {}", text(e, Constants.EVT_EVENT_ID));
                continue;
            }
            Map<String, Object> row = new LinkedHashMap<>(partition);
            row.put(Constants.QUESTION_ID, questionId);
            row.put(Constants.USER_ID, userId);
            // the learner's name when they answered, for reports and the CSV; empty when the event has none
            row.put(Constants.USER_NAME, text(r, Constants.EVT_NAME));
            row.put(Constants.ANSWER, answer.toString());
            JsonNode correct = r.get(Constants.EVT_IS_CORRECT);
            row.put(Constants.IS_CORRECT, correct != null && correct.isBoolean() ? correct.asBoolean() : null);
            row.put(Constants.ANSWERED_ON, instant(r.get(Constants.EVT_ANSWERED_ON)));
            row.put(Constants.PUSH_SEQ, pushSeq);
            row.put(Constants.CLOSED_ON, closedOn);
            row.put(Constants.CLOSED_REASON, closedReason);
            rows.add(row);
        }
        String eventId = text(e, Constants.EVT_EVENT_ID);
        return Flux.fromIterable(rows)
                .flatMap(row -> cassandra.insertRecord(keyspace, Constants.TABLE_RTS_RESPONSE, row), writeConcurrency)
                .then(Mono.fromSupplier(() -> {
                    log.info("rts.response: {} answers of question {} saved ({} {}, {})", rows.size(), questionId,
                            partition.get(Constants.BATCH_ID), partition.get(Constants.GROUP_ID), closedReason);
                    return new Outcome(Constants.EVT_QUESTION_RESPONSES, eventId, rows.size());
                }));
    }

    // ---------------------------------------------------------------- RTS_SESSION_ENDED

    private Mono<Outcome> sessionEnded(JsonNode e) {
        Map<String, Object> partition = partition(e);
        Map<String, Object> linkKey = new LinkedHashMap<>();
        linkKey.put(Constants.PROGRAM_ID, partition.get(Constants.PROGRAM_ID));
        linkKey.put(Constants.SESSION_ID, partition.get(Constants.SESSION_ID));
        linkKey.put(Constants.BATCH_ID, partition.get(Constants.BATCH_ID));
        linkKey.put(Constants.GROUP_ID, partition.get(Constants.GROUP_ID));
        String eventId = text(e, Constants.EVT_EVENT_ID);
        return responders(partition).flatMap(responders -> {
            Instant endedOn = instant(e.get(Constants.EVT_ENDED_ON));
            Map<String, Object> set = new LinkedHashMap<>();
            set.put(Constants.LIVE_STATUS, Constants.LIVE_STATUS_ENDED);
            set.put(Constants.ENDED_ON, endedOn);
            set.put(Constants.END_REASON, text(e, Constants.EVT_END_REASON));
            set.put(Constants.ENDED_BY, text(e, Constants.EVT_ENDED_BY));
            set.put(Constants.JOINED_COUNT, e.hasNonNull(Constants.EVT_JOINED_COUNT)
                    ? e.get(Constants.EVT_JOINED_COUNT).asInt() : null);
            set.put(Constants.RESPONDER_COUNT, responders);
            // the same values the WebSocket module's run-end record writes (RtsSessionService.end), so either can be first
            set.put(Constants.UPDATED_ON, endedOn != null ? endedOn : Instant.now());
            return cassandra.updateRecord(keyspace, Constants.TABLE_RTS_SESSION_LINK, set, linkKey)
                    .then(Mono.fromSupplier(() -> {
                        log.info("rts.response: session {} {} of batch {} ended ({}), {} responders", linkKey.get(
                                Constants.SESSION_ID), linkKey.get(Constants.GROUP_ID), linkKey.get(Constants.BATCH_ID),
                                set.get(Constants.END_REASON), responders);
                        return new Outcome(Constants.EVT_SESSION_ENDED, eventId, 1);
                    }));
        });
    }

    /** Distinct learners with at least one answer in the response partition. */
    private Mono<Integer> responders(Map<String, Object> partition) {
        Set<Object> users = new HashSet<>();
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_RESPONSE, partition,
                        List.of(Constants.USER_ID), null)
                .doOnNext(r -> users.add(r.get(Constants.USER_ID)))
                .then(Mono.fromSupplier(users::size));
    }

    // ---------------------------------------------------------------- reading the event

    private JsonNode parse(String json) {
        if (json == null || json.isBlank()) {
            throw new BadEventException("Empty event");
        }
        try {
            JsonNode n = mapper.readTree(json);
            if (n == null || !n.isObject()) {
                throw new BadEventException("Event is not a JSON object");
            }
            return n;
        } catch (BadEventException e) {
            throw e;
        } catch (Exception e) {
            throw new BadEventException("Event is not JSON", e);
        }
    }

    /** The rts_response partition key (also the link row's ids). */
    private static Map<String, Object> partition(JsonNode e) {
        Map<String, Object> key = new HashMap<>();
        key.put(Constants.PROGRAM_ID, required(e, Constants.EVT_PROGRAM_ID));
        key.put(Constants.BATCH_ID, required(e, Constants.EVT_BATCH_ID));
        key.put(Constants.SESSION_ID, required(e, Constants.EVT_SESSION_ID));
        // events queued before the rename (8 Dec 2026) carry "groupId"
        String groupId = text(e, Constants.EVT_GROUP_ID);
        key.put(Constants.GROUP_ID, groupId != null ? groupId : required(e, Constants.LEGACY_KEY_GROUP_ID));
        Map<String, Object> ordered = new LinkedHashMap<>();
        for (String c : List.of(Constants.PROGRAM_ID, Constants.BATCH_ID, Constants.SESSION_ID, Constants.GROUP_ID)) {
            ordered.put(c, key.get(c));
        }
        return ordered;
    }

    private static String required(JsonNode e, String field) {
        String v = text(e, field);
        if (v == null) {
            throw new BadEventException(field + " is missing");
        }
        return v;
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        if (v == null || v.isNull()) {
            return null;
        }
        String s = v.asText();
        return s.isBlank() ? null : s;
    }

    /** rts_response.question_id is a timeuuid (= rts_question.question_id). */
    private static UUID timeuuid(String id) {
        try {
            UUID u = UUID.fromString(id);
            if (u.version() != TIMEUUID_VERSION) {
                throw new BadEventException("questionId is not a timeuuid: " + id);
            }
            return u;
        } catch (IllegalArgumentException e) {
            throw new BadEventException("questionId is not a UUID: " + id, e);
        }
    }

    /** Epoch milliseconds (as the producer sends them); null when missing. */
    private static Instant instant(JsonNode n) {
        return n == null || !n.canConvertToLong() ? null : Instant.ofEpochMilli(n.asLong());
    }
}
