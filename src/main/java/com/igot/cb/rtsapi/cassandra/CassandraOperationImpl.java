package com.igot.cb.rtsapi.cassandra;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DriverException;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.igot.cb.rtsapi.cassandra.CassandraSessionProvider.ReactiveCql;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * {@link CassandraOperation} over Spring's ReactiveCqlTemplate and the lazily opened session of
 * {@link CassandraSessionProvider} (non-blocking; the pod starts while Cassandra is down). Each query text is
 * prepared once and the prepared statement kept (a failed prepare is not kept, so the next call tries again).
 */
@Component
public class CassandraOperationImpl implements CassandraOperation {

    private static final Logger log = LoggerFactory.getLogger(CassandraOperationImpl.class);

    private final CassandraSessionProvider sessions;
    /** query text → prepared statement; the texts come from code only, so this stays small. */
    private final Map<String, Mono<PreparedStatement>> prepared = new ConcurrentHashMap<>();

    public CassandraOperationImpl(CassandraSessionProvider sessions) {
        this.sessions = sessions;
    }

    @Override
    public Mono<Void> insertRecord(String keyspace, String table, Map<String, Object> request) {
        return Mono.defer(() -> {
            Map<String, Object> values = withoutNulls(request);
            return bind(CassandraUtil.getPreparedStatement(keyspace, table, values), values.values())
                    .flatMap(this::execute);
        }).then().onErrorMap(e -> failure(Constants.OP_INSERT + table, e));
    }

    @Override
    public Mono<Boolean> insertRecordIfNotExists(String keyspace, String table, Map<String, Object> request) {
        return Mono.defer(() -> {
            Map<String, Object> values = withoutNulls(request);
            return bind(CassandraUtil.getInsertIfNotExistsStatement(keyspace, table, values), values.values())
                    .map(st -> st.setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL))
                    .flatMap(this::execute); // the [applied] column of the conditional insert
        }).onErrorMap(e -> failure(Constants.OP_CONDITIONAL_INSERT + table, e));
    }

    @Override
    public Mono<Void> insertRecords(List<TableRecord> records) {
        return Flux.defer(() -> Flux.fromIterable(records))
                .concatMap(r -> {
                    Map<String, Object> values = withoutNulls(r.values());
                    return bind(CassandraUtil.getPreparedStatement(r.keyspace(), r.table(), values), values.values());
                })
                .collectList()
                .flatMap(statements -> {
                    BatchStatementBuilder batch = BatchStatement.builder(DefaultBatchType.LOGGED);
                    statements.forEach(batch::addStatement);
                    return execute(batch.build());
                })
                .then().onErrorMap(e -> failure(Constants.OP_BATCH_INSERT, e));
    }

    @Override
    public Mono<Void> updateAndInsertRecords(List<TableUpdate> updates, List<TableRecord> inserts) {
        Flux<BoundStatement> updateStatements = Flux.defer(() -> Flux.fromIterable(updates))
                .concatMap(u -> {
                    List<Object> values = new ArrayList<>(u.updateAttributes().values());
                    values.addAll(u.compositeKey().values());
                    return bind(CassandraUtil.getUpdateStatement(u.keyspace(), u.table(), u.updateAttributes(),
                            u.compositeKey()), values);
                });
        Flux<BoundStatement> insertStatements = Flux.defer(() -> Flux.fromIterable(inserts))
                .concatMap(r -> {
                    Map<String, Object> values = withoutNulls(r.values());
                    return bind(CassandraUtil.getPreparedStatement(r.keyspace(), r.table(), values), values.values());
                });
        return Flux.concat(updateStatements, insertStatements)
                .collectList()
                .flatMap(statements -> {
                    BatchStatementBuilder batch = BatchStatement.builder(DefaultBatchType.LOGGED);
                    statements.forEach(batch::addStatement);
                    return execute(batch.build());
                })
                .then().onErrorMap(e -> failure(Constants.OP_BATCH_WRITE, e));
    }

    @Override
    public Flux<Map<String, Object>> getRecordsByProperties(String keyspace, String table,
            Map<String, Object> propertyMap, List<String> fields, Integer limit) {
        return Mono.defer(() -> bind(CassandraUtil.getSelectStatement(keyspace, table, propertyMap, fields, limit),
                        propertyMap == null ? List.of() : propertyMap.values()))
                .flatMapMany(st -> sessions.reactive().flatMapMany(cql -> cql.template().queryForRows(st)))
                .map(CassandraUtil::toMap)
                .onErrorMap(e -> failure(Constants.OP_READ + table, e));
    }

    @Override
    public Mono<Map<String, Object>> updateRecord(String keyspace, String table, Map<String, Object> updateAttributes,
            Map<String, Object> compositeKey) {
        return Mono.defer(() -> {
            List<Object> values = new ArrayList<>(updateAttributes.values());
            values.addAll(compositeKey.values());
            return bind(CassandraUtil.getUpdateStatement(keyspace, table, updateAttributes, compositeKey), values)
                    .flatMap(this::execute);
        }).thenReturn(updateAttributes).onErrorMap(e -> failure(Constants.OP_UPDATE + table, e));
    }

    @Override
    public Mono<Boolean> updateRecordIf(String keyspace, String table, Map<String, Object> updateAttributes,
            Map<String, Object> compositeKey, Map<String, Object> conditions) {
        return Mono.defer(() -> {
            List<Object> values = new ArrayList<>(updateAttributes.values());
            values.addAll(compositeKey.values());
            values.addAll(conditions.values());
            return bind(CassandraUtil.getConditionalUpdateStatement(keyspace, table, updateAttributes, compositeKey,
                    conditions), values)
                    .map(st -> st.setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL))
                    .flatMap(this::execute); // execute answers the [applied] column of a conditional statement
        }).onErrorMap(e -> failure(Constants.OP_CONDITIONAL_UPDATE + table, e));
    }

    @Override
    public Mono<Void> deleteRecord(String keyspace, String table, Map<String, Object> compositeKey) {
        return Mono.defer(() -> bind(CassandraUtil.getDeleteStatement(keyspace, table, compositeKey),
                        compositeKey.values()).flatMap(this::execute))
                .then().onErrorMap(e -> failure(Constants.OP_DELETE + table, e));
    }

    private Mono<BoundStatement> bind(String query, Iterable<Object> values) {
        List<Object> list = new ArrayList<>();
        values.forEach(list::add);
        return prepare(query).map(ps -> ps.bind(list.toArray()));
    }

    private Mono<PreparedStatement> prepare(String query) {
        return prepared.computeIfAbsent(query, q -> sessions.reactive()
                .flatMap(cql -> cql.session().prepare(q))
                .cache(ps -> Duration.ofMillis(Long.MAX_VALUE), e -> Duration.ZERO, () -> Duration.ZERO));
    }

    private Mono<Boolean> execute(com.datastax.oss.driver.api.core.cql.Statement<?> statement) {
        return sessions.reactive().map(ReactiveCql::template).flatMap(t -> t.execute(statement));
    }

    private static Map<String, Object> withoutNulls(Map<String, Object> values) {
        Map<String, Object> m = new LinkedHashMap<>();
        values.forEach((k, v) -> {
            if (v != null) {
                m.put(k, v);
            }
        });
        return m;
    }

    /** Logs and turns any Cassandra failure into RTS_TRY_AGAIN (never the driver's message, which can hold hosts). */
    private static Throwable failure(String what, Throwable e) {
        if (e instanceof RtsApiException) {
            return e;
        }
        if (e instanceof DataAccessException || e instanceof DriverException) {
            log.warn("Cassandra {} failed: {}", what, e.toString());
        } else {
            log.error("Cassandra {} failed", what, e);
        }
        return RtsApiException.tryAgain();
    }
}
