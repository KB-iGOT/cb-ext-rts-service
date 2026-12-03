package com.igot.cb.loadgen;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.channel.ChannelOption;
import jakarta.annotation.PreDestroy;
import java.net.InetSocketAddress;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;
import reactor.netty.resources.LoopResources;

/**
 * Drives a target RTS server with N simulated surveys. The session count and all timings can change while it
 * runs; scaling up queues new sessions behind the connect-rate limit, scaling down ends the newest sessions.
 */
@Component
public class LoadTestRunner {

    private static final Logger log = LoggerFactory.getLogger(LoadTestRunner.class);

    public enum State { IDLE, RUNNING, STOPPING, STOPPED }

    private final ObjectMapper mapper;
    private final LoopResources loops;
    private final HttpClient statsClient;
    private final List<SimSession> sessions = new ArrayList<>();
    private final Queue<SimClient> connectQueue = new ConcurrentLinkedQueue<>();
    private volatile State state = State.IDLE;
    private volatile LoadTestConfig config = LoadTestConfig.defaults();
    private volatile LoadTestMetrics metrics = new LoadTestMetrics();
    private volatile List<HttpClient> wsClients = List.of();
    private Disposable throttle;
    private double budget;
    private int nextIndex;
    private int runId;
    private long startedAt;
    private long lastSampleAt;
    private long lastSent;
    private long lastReceived;
    private long lastRecorded;

    public LoadTestRunner(ObjectMapper mapper, @Value("${loadgen.event-loop-threads:0}") int eventLoopThreads) {
        this.mapper = mapper;
        int threads = eventLoopThreads > 0 ? eventLoopThreads : Runtime.getRuntime().availableProcessors();
        this.loops = LoopResources.create("rts-loadgen", threads, true);
        this.statsClient = HttpClient.create(ConnectionProvider.builder("target-stats").maxConnections(4).build())
                .responseTimeout(Duration.ofSeconds(5));
    }

    /** GET {targetHttpUrl}/stats of the server under test, so one port-forward to the load generator is enough. */
    public Mono<String> targetStats() {
        return statsClient.get().uri(config.targetHttpUrl() + "/stats")
                .responseSingle((res, buf) -> res.status().code() == 200 ? buf.asString()
                        : Mono.error(new IllegalStateException("target /stats returned " + res.status())));
    }

    ObjectMapper mapper() {
        return mapper;
    }

    LoadTestConfig config() {
        return config;
    }

    // ---------------------------------------------------------------- control

    public synchronized Map<String, Object> start(LoadTestConfig request) {
        if (state == State.RUNNING || state == State.STOPPING) {
            throw new IllegalStateException("A run is already in progress; stop it or PATCH /loadtest/config");
        }
        LoadTestConfig cfg = LoadTestConfig.defaults().merge(request);
        cfg.validate();
        config = cfg;
        metrics = new LoadTestMetrics();
        runId++;
        nextIndex = 0;
        sessions.clear();
        connectQueue.clear();
        wsClients = buildClients(cfg.sourceAddresses());
        startedAt = lastSampleAt = System.currentTimeMillis();
        lastSent = lastReceived = lastRecorded = 0;
        state = State.RUNNING;
        throttle = Flux.interval(java.time.Duration.ofMillis(100)).subscribe(t -> drain());
        log.info("Load test run {} starting: {}", runId, cfg);
        scaleTo(cfg.sessions());
        return status();
    }

    /** Applies any non-null field now; a new session count scales the run up or down. */
    public synchronized Map<String, Object> update(LoadTestConfig patch) {
        LoadTestConfig cfg = config.merge(patch);
        cfg.validate();
        if (patch.sourceAddresses() != null && state == State.RUNNING) {
            wsClients = buildClients(cfg.sourceAddresses());
        }
        config = cfg;
        if (state == State.RUNNING && patch.sessions() != null) {
            scaleTo(cfg.sessions());
        }
        log.info("Load test config updated: {}", cfg);
        return status();
    }

    public synchronized Map<String, Object> scale(int count) {
        return update(new LoadTestConfig(null, null, null, count, null, null, null, null, null, null, null, null, null,
                null, null));
    }

    public synchronized Map<String, Object> stop() {
        if (state != State.RUNNING) {
            return status();
        }
        state = State.STOPPING;
        connectQueue.clear();
        sessions.forEach(SimSession::stop);
        log.info("Load test run {} stopping {} sessions", runId, sessions.size());
        reactor.core.scheduler.Schedulers.parallel().schedule(() -> {
            synchronized (this) {
                if (throttle != null) {
                    throttle.dispose();
                }
                state = State.STOPPED;
            }
        }, 6, java.util.concurrent.TimeUnit.SECONDS);
        return status();
    }

    private void scaleTo(int target) {
        while (sessions.size() < target) {
            int i = ++nextIndex;
            String code = String.format("%s%d-%06d", config.codePrefix(), runId, i);
            SimSession s = new SimSession(i, code, config.learnersPerSession(), this, metrics);
            sessions.add(s);
            s.start();
        }
        while (sessions.size() > target) {
            SimSession s = sessions.remove(sessions.size() - 1);
            connectQueue.removeIf(c -> c.session == s);
            s.stop();
        }
    }

    // ---------------------------------------------------------------- connecting

    void enqueue(SimClient c) {
        connectQueue.add(c);
    }

    /** Runs every 100 ms: opens up to connectRatePerSec / 10 sockets. */
    private void drain() {
        int rate = config.connectRatePerSec();
        budget = Math.min(budget + rate / 10.0, Math.max(1, rate / 10.0));
        SimClient c;
        while (budget >= 1 && (c = connectQueue.poll()) != null) {
            budget--;
            if (!c.session.stopped()) {
                connect(c);
            }
        }
    }

    private void connect(SimClient c) {
        List<HttpClient> clients = wsClients;
        HttpClient http = clients.get(Math.floorMod(c.userId.hashCode(), clients.size()));
        String role = c.kind == SimClient.Kind.COORDINATOR ? "COORDINATOR" : "PARTICIPANT";
        LoadTestConfig cfg = config;
        // several comma-separated targets = pods behind a load balancer; each socket picks one by user id
        String[] targets = cfg.targetWsUrl().split(",");
        String target = targets[Math.floorMod(c.userId.hashCode() * 31 + 7, targets.length)].trim();
        // identity in the query string: cb-ext-rts-service has no join API
        Mono<String> url = Mono.just(target + "?rtsCode=" + c.session.rtsCode + "&userId=" + enc(c.userId)
                + "&role=" + role + "&name=" + enc(c.userId));
        c.connect(http, url);
    }

    private List<HttpClient> buildClients(List<String> sourceAddresses) {
        HttpClient base = HttpClient.create(ConnectionProvider.newConnection())
                .runOn(loops)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 10_000);
        if (sourceAddresses == null || sourceAddresses.isEmpty()) {
            return List.of(base);
        }
        List<HttpClient> out = new ArrayList<>();
        for (String addr : sourceAddresses) {
            out.add(base.bindAddress(() -> new InetSocketAddress(addr, 0)));
        }
        return out;
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }

    // ---------------------------------------------------------------- status

    public synchronized Map<String, Object> status() {
        LoadTestMetrics m = metrics;
        long now = System.currentTimeMillis();
        double secs = Math.max(0.001, (now - lastSampleAt) / 1000.0);
        long sent = m.framesSent.sum();
        long received = m.framesReceived.sum();
        long recorded = m.recorded.sum();
        Map<String, Object> rates = new LinkedHashMap<>();
        rates.put("framesSentPerSec", Math.round((sent - lastSent) / secs));
        rates.put("framesReceivedPerSec", Math.round((received - lastReceived) / secs));
        rates.put("answersRecordedPerSec", Math.round((recorded - lastRecorded) / secs));
        if (now - lastSampleAt >= 1000) {
            lastSampleAt = now;
            lastSent = sent;
            lastReceived = received;
            lastRecorded = recorded;
        }
        int expectedSockets = sessions.size() * (1 + config.learnersPerSession());

        Map<String, Object> s = new LinkedHashMap<>();
        s.put("state", state);
        s.put("runId", runId);
        s.put("elapsedSec", state == State.IDLE ? 0 : (now - startedAt) / 1000);
        s.put("config", config);
        s.put("sessions", Map.of("target", config.sessions(), "active", sessions.size(),
                "started", m.sessionsStarted.sum()));
        s.put("connections", ordered(
                "open", m.open.get(),
                "expected", expectedSockets,
                "queued", connectQueue.size(),
                "attempted", m.connectAttempts.sum(),
                "ok", m.connectOk.sum(),
                "failed", m.connectFailed.sum(),
                "closedUnexpectedly", m.closedUnexpectedly.sum()));
        s.put("rates", rates);
        s.put("questions", ordered(
                "pushesSent", m.pushesSent.sum(),
                "pushesAccepted", m.pushesAccepted.sum(),
                "receivedByLearners", m.questionsReceived.sum(),
                "deliveryReports", m.deliveryReports.sum(),
                "reportedDelivered", m.delivered.sum(),
                "reportedFailed", m.deliveryFailed.sum()));
        s.put("answers", ordered(
                "sent", m.answersSent.sum(),
                "recorded", recorded,
                "notRecorded", LoadTestMetrics.sums(m.notRecorded)));
        s.put("latencyMs", ordered(
                "pushToLearner", LoadTestMetrics.latency(m.pushLatency),
                "answerRoundTrip", LoadTestMetrics.latency(m.answerRtt),
                "connect", LoadTestMetrics.latency(m.connectTime)));
        s.put("events", ordered("participantLeft", m.participantLeft.sum(),
                "coordinatorAway", m.coordinatorAway.sum()));
        s.put("errors", LoadTestMetrics.sums(m.errors));
        return s;
    }

    private static Map<String, Object> ordered(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    @PreDestroy
    void shutdown() {
        stop();
        loops.dispose();
    }
}
