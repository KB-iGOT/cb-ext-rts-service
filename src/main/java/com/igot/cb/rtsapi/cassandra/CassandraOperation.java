package com.igot.cb.rtsapi.cassandra;

import java.util.List;
import java.util.Map;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Generic Cassandra access in the same style as the other iGOT services (cb-ext-course-service,
 * cb-ext-userprofile-service, common-util: insertRecord / getRecordsByProperties / updateRecord / deleteRecord with
 * column-name → value maps), but non-blocking: every method returns a Mono / Flux and never waits on a thread. The
 * shared common-util implementation can't be used here: it calls the blocking CqlSession.execute and brings in
 * spring-boot-starter-web, and this service runs on the Netty event loop shared with the WebSocket.
 *
 * <p>Column names come only from the service's code (never from a request) and are checked to be plain CQL
 * identifiers; values are always bound to "?" markers, never written into the query text. Errors: RTS_TRY_AGAIN
 * (Cassandra unreachable or failing), logged here.
 */
public interface CassandraOperation {

    /** One row for {@link #insertRecords}: keyspace, table and the column → value map. */
    record TableRecord(String keyspace, String table, Map<String, Object> values) {
    }

    /**
     * One UPDATE for {@link #updateAndInsertRecords}: the columns to set (a null value clears the column) of the row
     * with this primary key.
     */
    record TableUpdate(String keyspace, String table, Map<String, Object> updateAttributes,
            Map<String, Object> compositeKey) {
    }

    /** INSERT one row. Null values are left out (no tombstones). */
    Mono<Void> insertRecord(String keyspace, String table, Map<String, Object> request);

    /**
     * INSERT several rows, possibly into different tables, in one LOGGED batch: Cassandra applies all of them or none.
     * For small, related writes only (e.g. an interaction and its questions, at most 11 rows).
     */
    Mono<Void> insertRecords(List<TableRecord> records);

    /**
     * The UPDATEs, then the INSERTs, in one LOGGED batch, possibly across tables: Cassandra applies all of them or none.
     * For small, related writes only (e.g. an interaction edit: its row, the replaced questions and the new ones).
     */
    Mono<Void> updateAndInsertRecords(List<TableUpdate> updates, List<TableRecord> inserts);

    /**
     * SELECT the given fields (all when fields is null or empty) of the rows matching every entry of propertyMap
     * (column = value; a List value means column IN list). propertyMap must name the partition key. limit: null = no
     * limit. Rows come back as column → value maps.
     */
    Flux<Map<String, Object>> getRecordsByProperties(String keyspace, String table, Map<String, Object> propertyMap,
            List<String> fields, Integer limit);

    /** UPDATE the given columns of the row with this primary key. Returns updateAttributes. */
    Mono<Map<String, Object>> updateRecord(String keyspace, String table, Map<String, Object> updateAttributes,
            Map<String, Object> compositeKey);

    /**
     * UPDATE the given columns of the row with this primary key only if every entry of conditions holds (column =
     * value), as one Cassandra lightweight transaction (compare-and-set, serial consistency LOCAL_SERIAL): of two
     * callers that expect the same old value, only one succeeds, on whichever pod they run. One row only. True when
     * applied; false when a condition did not hold or there is no such row. A timeout of the transaction itself (its
     * outcome unknown) is an error, as for every other failure: RTS_TRY_AGAIN.
     */
    Mono<Boolean> updateRecordIf(String keyspace, String table, Map<String, Object> updateAttributes,
            Map<String, Object> compositeKey, Map<String, Object> conditions);

    /**
     * INSERT one row only if no row has its primary key yet (INSERT … IF NOT EXISTS, serial consistency LOCAL_SERIAL):
     * of simultaneous callers, on any pods, exactly one writes. Null values are left out. True when written; false
     * when the row already existed (it is then left as it was).
     */
    Mono<Boolean> insertRecordIfNotExists(String keyspace, String table, Map<String, Object> request);

    /** DELETE the row(s) with this (partial) primary key. */
    Mono<Void> deleteRecord(String keyspace, String table, Map<String, Object> compositeKey);
}
