package com.igot.cb.loadgen;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.client.WebsocketClientSpec;

/** One simulated socket (PC or learner). Behaviour lives in SimSession; this class only moves frames. */
final class SimClient {

    enum Kind { COORDINATOR, LEARNER }

    private static final WebsocketClientSpec SPEC = WebsocketClientSpec.builder().maxFramePayloadLength(65536).build();

    final SimSession session;
    final Kind kind;
    final String userId;
    private final LoadTestMetrics metrics;
    private final ObjectMapper mapper;
    private final Sinks.Many<String> out = Sinks.many().unicast().onBackpressureBuffer();
    private final AtomicBoolean open = new AtomicBoolean();
    private final AtomicBoolean finished = new AtomicBoolean();
    private final AtomicInteger seq = new AtomicInteger();
    /** requestId -> nanoTime sent, for answer round-trip time. */
    final Map<String, Long> pending = new ConcurrentHashMap<>();
    private volatile boolean closing;
    private volatile Disposable connection;

    SimClient(SimSession session, Kind kind, String userId, LoadTestMetrics metrics, ObjectMapper mapper) {
        this.session = session;
        this.kind = kind;
        this.userId = userId;
        this.metrics = metrics;
        this.mapper = mapper;
    }

    boolean isOpen() {
        return open.get();
    }

    void connect(HttpClient http, Mono<String> url) {
        if (closing) {
            return;
        }
        long t0 = System.nanoTime();
        metrics.connectAttempts.increment();
        connection = url.flatMapMany(u -> http.websocket(SPEC).uri(u).handle((in, o) -> {
                    open.set(true);
                    metrics.open.incrementAndGet();
                    metrics.connectOk.increment();
                    metrics.connectTime.record(Duration.ofNanos(System.nanoTime() - t0));
                    session.onOpen(this);
                    return Mono.firstWithSignal(
                            in.aggregateFrames().receive().asString().doOnNext(this::onFrame).then(),
                            o.sendString(out.asFlux()).then());
                }))
                .subscribe(v -> { }, e -> finished(true), () -> finished(false));
    }

    private void finished(boolean error) {
        if (!finished.compareAndSet(false, true)) {
            return;
        }
        if (open.getAndSet(false)) {
            metrics.open.decrementAndGet();
            if (!closing && !session.stopped()) {
                metrics.closedUnexpectedly.increment();
            }
        } else if (!closing) {
            metrics.connectFailed.increment();
        }
        session.onClosed(this);
    }

    private void onFrame(String text) {
        metrics.framesReceived.increment();
        try {
            session.onFrame(this, mapper.readTree(text));
        } catch (Exception e) {
            metrics.error("CLIENT_PARSE");
        }
    }

    String send(String event, Object data) {
        if (!open.get()) {
            return null;
        }
        String requestId = userId + "-" + seq.incrementAndGet();
        Map<String, Object> msg = new LinkedHashMap<>();
        msg.put("event", event);
        msg.put("requestId", requestId);
        msg.put("data", data == null ? Map.of() : data);
        try {
            if (out.tryEmitNext(mapper.writeValueAsString(msg)).isSuccess()) {
                metrics.framesSent.increment();
            }
        } catch (Exception e) {
            metrics.error("CLIENT_SERIALISE");
        }
        return requestId;
    }

    /** Graceful close; forced after 3 s if the server doesn't finish the close handshake. */
    void close() {
        closing = true;
        out.tryEmitComplete();
        Schedulers.parallel().schedule(() -> {
            Disposable d = connection;
            if (d != null && !finished.get()) {
                d.dispose();
                finished(false);
            }
        }, 3, java.util.concurrent.TimeUnit.SECONDS);
        if (connection == null) {
            finished.set(true);
        }
    }
}
