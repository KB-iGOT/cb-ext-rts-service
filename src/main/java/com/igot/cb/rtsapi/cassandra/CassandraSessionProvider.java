package com.igot.cb.rtsapi.cassandra;

import com.igot.cb.rtsapi.common.Constants;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.CqlSessionBuilder;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import jakarta.annotation.PreDestroy;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.cassandra.ReactiveSession;
import org.springframework.data.cassandra.core.cql.ReactiveCqlTemplate;
import org.springframework.data.cassandra.core.cql.session.DefaultBridgedReactiveSession;
import org.springframework.data.cassandra.core.cql.session.DefaultReactiveSessionFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * One shared Cassandra session for the REST APIs, opened on first use (asynchronously) and kept. A failed connect is
 * not cached, so the next call tries again; the pod starts and the WebSocket keeps working while Cassandra is down.
 */
@Component
public class CassandraSessionProvider {

    private static final Logger log = LoggerFactory.getLogger(CassandraSessionProvider.class);

    private final RtsApiSettings.Cassandra cfg;
    private final AtomicReference<CqlSession> opened = new AtomicReference<>();
    private final Mono<CqlSession> session;

    public CassandraSessionProvider(RtsApiSettings settings) {
        this.cfg = settings.cassandra();
        // builder() and buildAsync() set the driver up synchronously (config, Netty) on the subscribing thread: never a
        // Reactor parallel or event-loop thread that is also running rooms and requests
        this.session = Mono.defer(() -> Mono.fromCompletionStage(builder().buildAsync()))
                .subscribeOn(Schedulers.boundedElastic())
                .doOnNext(s -> {
                    opened.set(s);
                    log.info("Cassandra session open: {} keyspace {}", cfg.contactPoints(), cfg.keyspace());
                })
                .doOnError(e -> log.warn("Cassandra connect failed ({}): {}", cfg.contactPoints(), e.toString()))
                .cache(s -> Duration.ofMillis(Long.MAX_VALUE), e -> Duration.ZERO, () -> Duration.ZERO);
    }

    public Mono<CqlSession> session() {
        return session;
    }

    /**
     * Spring's reactive (non-blocking) CQL access over the same lazily opened session. A new wrapper per call is cheap
     * (no connection is opened; the session is shared), so a failed connect is retried on the next call as before.
     */
    public Mono<ReactiveCql> reactive() {
        return session.map(s -> {
            ReactiveSession rs = new DefaultBridgedReactiveSession(s);
            return new ReactiveCql(rs, new ReactiveCqlTemplate(new DefaultReactiveSessionFactory(rs)));
        });
    }

    /** session: for preparing statements; template: for executing them. */
    public record ReactiveCql(ReactiveSession session, ReactiveCqlTemplate template) {
    }

    private CqlSessionBuilder builder() {
        CqlSessionBuilder b = CqlSession.builder()
                .withLocalDatacenter(cfg.localDatacenter())
                .withKeyspace(cfg.keyspace())
                .withConfigLoader(DriverConfigLoader.programmaticBuilder()
                        .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, cfg.requestTimeout())
                        .withDuration(DefaultDriverOption.CONNECTION_INIT_QUERY_TIMEOUT, cfg.requestTimeout())
                        .build());
        for (String hp : cfg.contactPoints()) {
            String s = hp.trim();
            int colon = s.lastIndexOf(':');
            String host = colon > 0 ? s.substring(0, colon) : s;
            int port = colon > 0 ? Integer.parseInt(s.substring(colon + 1)) : 9042;
            b.addContactPoint(new InetSocketAddress(host, port));
        }
        if (cfg.username() != null && !cfg.username().isBlank()) {
            b.withAuthCredentials(cfg.username(), cfg.password() == null ? Constants.EMPTY : cfg.password());
        }
        return b;
    }

    @PreDestroy
    void close() {
        CqlSession s = opened.get();
        if (s != null) {
            s.closeAsync();
        }
    }
}
