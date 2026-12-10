package com.igot.cb.rtsapi.events;

import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Tests: the two tables the rts.response consumer writes, in memory, keyed by their real primary keys (so a second
 * write of the same event overwrites, as in Cassandra). failNext: the next n writes fail with RTS_TRY_AGAIN, as when
 * Cassandra is down.
 */
public class InMemoryCassandra implements CassandraOperation {

    /** rts_response: (program, batch, session, group, question, user) -> row. */
    public final Map<List<Object>, Map<String, Object>> responses = new ConcurrentHashMap<>();
    /** rts_session_link: (program, session, batch, group) -> columns set so far. */
    public final Map<List<Object>, Map<String, Object>> links = new ConcurrentHashMap<>();
    public final AtomicInteger failNext = new AtomicInteger();
    public final AtomicInteger writes = new AtomicInteger();

    private Mono<Void> maybeFail() {
        return failNext.getAndUpdate(n -> Math.max(0, n - 1)) > 0
                ? Mono.error(RtsApiException.tryAgain()) : Mono.empty();
    }

    @Override
    public Mono<Void> insertRecord(String keyspace, String table, Map<String, Object> request) {
        if (!Constants.TABLE_RTS_RESPONSE.equals(table)) {
            return Mono.error(new UnsupportedOperationException(table));
        }
        return maybeFail().then(Mono.fromRunnable(() -> {
            writes.incrementAndGet();
            Map<String, Object> row = new LinkedHashMap<>();
            request.forEach((k, v) -> {
                if (v != null) {
                    row.put(k, v);
                }
            });
            responses.put(List.of(request.get(Constants.PROGRAM_ID), request.get(Constants.BATCH_ID),
                    request.get(Constants.SESSION_ID), request.get(Constants.GROUP_ID),
                    request.get(Constants.QUESTION_ID), request.get(Constants.USER_ID)), row);
        }));
    }

    @Override
    public Mono<Map<String, Object>> updateRecord(String keyspace, String table, Map<String, Object> set,
            Map<String, Object> key) {
        if (!Constants.TABLE_RTS_SESSION_LINK.equals(table)) {
            return Mono.error(new UnsupportedOperationException(table));
        }
        return maybeFail().then(Mono.fromCallable(() -> {
            writes.incrementAndGet();
            Map<String, Object> row = links.computeIfAbsent(List.copyOf(key.values()), k -> new ConcurrentHashMap<>());
            set.forEach((k, v) -> {
                if (v == null) {
                    row.remove(k);
                } else {
                    row.put(k, v);
                }
            });
            return set;
        }));
    }

    /** The consumer never makes conditional writes. */
    @Override
    public Mono<Boolean> updateRecordIf(String keyspace, String table, Map<String, Object> updateAttributes,
            Map<String, Object> compositeKey, Map<String, Object> conditions) {
        return Mono.error(new UnsupportedOperationException(table));
    }

    /** The consumer never makes conditional writes. */
    @Override
    public Mono<Boolean> insertRecordIfNotExists(String keyspace, String table, Map<String, Object> request) {
        return Mono.error(new UnsupportedOperationException(table));
    }

    @Override
    public Flux<Map<String, Object>> getRecordsByProperties(String keyspace, String table,
            Map<String, Object> propertyMap, List<String> fields, Integer limit) {
        if (!Constants.TABLE_RTS_RESPONSE.equals(table)) {
            return Flux.error(new UnsupportedOperationException(table));
        }
        List<Map<String, Object>> out = new ArrayList<>();
        responses.values().forEach(r -> {
            if (propertyMap.entrySet().stream().allMatch(e -> e.getValue().equals(r.get(e.getKey())))) {
                out.add(r);
            }
        });
        return Flux.fromIterable(out);
    }

    @Override
    public Mono<Void> insertRecords(List<TableRecord> records) {
        return Mono.error(new UnsupportedOperationException());
    }

    @Override
    public Mono<Void> updateAndInsertRecords(List<TableUpdate> updates, List<TableRecord> inserts) {
        return Mono.error(new UnsupportedOperationException());
    }

    @Override
    public Mono<Void> deleteRecord(String keyspace, String table, Map<String, Object> compositeKey) {
        return Mono.error(new UnsupportedOperationException());
    }
}
