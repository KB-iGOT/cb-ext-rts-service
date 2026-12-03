package com.igot.cb.loadgen;

import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.distribution.HistogramSnapshot;
import io.micrometer.core.instrument.distribution.ValueAtPercentile;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/** Client-side numbers of one run. Latency percentiles cover roughly the last minute. */
final class LoadTestMetrics {

    final LongAdder connectAttempts = new LongAdder();
    final LongAdder connectOk = new LongAdder();
    final LongAdder connectFailed = new LongAdder();
    final LongAdder closedUnexpectedly = new LongAdder();
    final AtomicLong open = new AtomicLong();
    final LongAdder framesSent = new LongAdder();
    final LongAdder framesReceived = new LongAdder();
    final LongAdder sessionsStarted = new LongAdder();
    final LongAdder pushesSent = new LongAdder();
    final LongAdder pushesAccepted = new LongAdder();
    final LongAdder questionsReceived = new LongAdder();
    final LongAdder answersSent = new LongAdder();
    final LongAdder recorded = new LongAdder();
    final LongAdder delivered = new LongAdder();
    final LongAdder deliveryFailed = new LongAdder();
    final LongAdder deliveryReports = new LongAdder();
    final LongAdder participantLeft = new LongAdder();
    final LongAdder coordinatorAway = new LongAdder();
    final Map<String, LongAdder> notRecorded = new ConcurrentHashMap<>();
    final Map<String, LongAdder> errors = new ConcurrentHashMap<>();

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    final Timer connectTime = timer("connect");
    final Timer pushLatency = timer("push");
    final Timer answerRtt = timer("answer");

    private Timer timer(String name) {
        return Timer.builder(name)
                .publishPercentiles(0.5, 0.95, 0.99)
                .percentilePrecision(2)
                .distributionStatisticExpiry(Duration.ofSeconds(60))
                .distributionStatisticBufferLength(3)
                .register(registry);
    }

    void notRecorded(String code) {
        notRecorded.computeIfAbsent(code, k -> new LongAdder()).increment();
    }

    void error(String code) {
        errors.computeIfAbsent(code, k -> new LongAdder()).increment();
    }

    static Map<String, Object> latency(Timer t) {
        HistogramSnapshot s = t.takeSnapshot();
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("count", s.count());
        for (ValueAtPercentile v : s.percentileValues()) {
            m.put("p" + Math.round(v.percentile() * 100), Math.round(v.value(TimeUnit.MILLISECONDS) * 10) / 10.0);
        }
        m.put("max", Math.round(s.max(TimeUnit.MILLISECONDS) * 10) / 10.0);
        return m;
    }

    static Map<String, Long> sums(Map<String, LongAdder> m) {
        Map<String, Long> out = new TreeMap<>();
        m.forEach((k, v) -> out.put(k, v.sum()));
        return out;
    }
}
