package com.igot.cb.loadgen;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * One simulated survey: a PC that starts, pushes a question every interval, stops answers after the answer
 * window and shows results; learners that answer each question after a random think time.
 */
final class SimSession {

    private static final String[] WORDS = {"integrity", "service", "teamwork", "सेवा", "learning", "trust", "impact"};

    final int index;
    final String rtsCode;
    private final LoadTestRunner runner;
    private final LoadTestMetrics metrics;
    private final Scheduler timers = Schedulers.parallel();
    final SimClient pc;
    final List<SimClient> learners = new ArrayList<>();
    private final List<Disposable> scheduled = new ArrayList<>();
    private volatile boolean stopped;
    private volatile boolean started;
    private volatile String lastPushId;
    private int pushNo;

    SimSession(int index, String rtsCode, int learnerCount, LoadTestRunner runner, LoadTestMetrics metrics) {
        this.index = index;
        this.rtsCode = rtsCode;
        this.runner = runner;
        this.metrics = metrics;
        this.pc = new SimClient(this, SimClient.Kind.COORDINATOR, rtsCode + "-pc", metrics, runner.mapper());
        for (int i = 1; i <= learnerCount; i++) {
            learners.add(new SimClient(this, SimClient.Kind.LEARNER, rtsCode + "-L" + i, metrics, runner.mapper()));
        }
    }

    boolean stopped() {
        return stopped;
    }

    int openSockets() {
        int n = pc.isOpen() ? 1 : 0;
        for (SimClient l : learners) {
            if (l.isOpen()) {
                n++;
            }
        }
        return n;
    }

    /** Learners are queued first so most of them are waiting when the PC starts. */
    void start() {
        learners.forEach(runner::enqueue);
        runner.enqueue(pc);
    }

    void stop() {
        stopped = true;
        synchronized (scheduled) {
            scheduled.forEach(Disposable::dispose);
            scheduled.clear();
        }
        if (pc.isOpen()) {
            pc.send("END_SESSION", null);
        }
        timers.schedule(() -> {
            pc.close();
            learners.forEach(SimClient::close);
        }, 2, TimeUnit.SECONDS);
    }

    private void later(Duration delay, Runnable r) {
        if (stopped) {
            return;
        }
        Disposable d = timers.schedule(() -> {
            if (!stopped) {
                r.run();
            }
        }, delay.toMillis(), TimeUnit.MILLISECONDS);
        synchronized (scheduled) {
            scheduled.removeIf(Disposable::isDisposed);
            scheduled.add(d);
        }
    }

    // ---------------------------------------------------------------- events

    void onOpen(SimClient c) {
        if (c == pc) {
            later(Duration.ofSeconds(runner.config().startAfterSec()), () -> pc.send("START_SESSION", null));
        }
    }

    void onClosed(SimClient c) {
        // A load test measures; it does not reconnect. Unexpected closes are counted in metrics.
    }

    void onFrame(SimClient c, JsonNode f) {
        String event = f.path("event").asText();
        if ("ERROR".equals(f.path("status").asText()) || "ERROR".equals(event)) {
            metrics.error(f.at("/error/code").asText("UNKNOWN"));
        }
        if (c.kind == SimClient.Kind.COORDINATOR) {
            onPcFrame(event, f);
        } else {
            onLearnerFrame(c, event, f);
        }
    }

    private void onPcFrame(String event, JsonNode f) {
        switch (event) {
            case "START_SESSION_RESULT" -> {
                if ("OK".equals(f.path("status").asText()) && !started) {
                    started = true;
                    metrics.sessionsStarted.increment();
                    LoadTestConfig cfg = runner.config();
                    long first = cfg.staggerPushes()
                            ? ThreadLocalRandom.current().nextLong(cfg.questionIntervalSec() * 1000L) + 500
                            : 1000;
                    later(Duration.ofMillis(first), this::pushCycle);
                }
            }
            case "PUSH_QUESTION_RESULT" -> {
                if ("OK".equals(f.path("status").asText())) {
                    lastPushId = f.at("/data/pushId").asText();
                    metrics.pushesAccepted.increment();
                }
            }
            case "PUSH_DELIVERY" -> {
                metrics.deliveryReports.increment();
                metrics.delivered.add(f.at("/data/delivered").asLong());
                metrics.deliveryFailed.add(f.at("/data/failed").size());
            }
            case "PARTICIPANT_LEFT" -> metrics.participantLeft.increment();
            default -> { }
        }
    }

    private void onLearnerFrame(SimClient c, String event, JsonNode f) {
        switch (event) {
            case "QUESTION_PUSHED" -> {
                metrics.questionsReceived.increment();
                long ts = f.path("ts").asLong(0);
                if (ts > 0) {
                    metrics.pushLatency.record(Duration.ofMillis(Math.max(0, System.currentTimeMillis() - ts)));
                }
                LoadTestConfig cfg = runner.config();
                if (ThreadLocalRandom.current().nextDouble() < cfg.answerProbability()) {
                    long think = ThreadLocalRandom.current().nextLong(Math.max(1, cfg.answerWindowSec() * 800L));
                    JsonNode data = f.path("data");
                    later(Duration.ofMillis(think), () -> answer(c, data));
                }
            }
            case "SUBMIT_ANSWER_RESULT" -> {
                Long sent = c.pending.remove(f.path("requestId").asText());
                if (sent != null) {
                    metrics.answerRtt.record(Duration.ofNanos(System.nanoTime() - sent));
                }
                if ("RECORDED".equals(f.path("status").asText())) {
                    metrics.recorded.increment();
                } else {
                    metrics.notRecorded(f.at("/error/code").asText("UNKNOWN"));
                }
            }
            case "COORDINATOR_AWAY" -> metrics.coordinatorAway.increment();
            default -> { }
        }
    }

    // ---------------------------------------------------------------- PC behaviour

    private void pushCycle() {
        LoadTestConfig cfg = runner.config();
        pushNo++;
        if (pc.send("PUSH_QUESTION", Map.of("question", question(cfg.questionType(), pushNo))) != null) {
            metrics.pushesSent.increment();
        }
        later(Duration.ofSeconds(cfg.answerWindowSec()), () -> {
            String pushId = lastPushId;
            if (pushId != null) {
                pc.send("STOP_ANSWERS", Map.of("pushId", pushId));
                if (runner.config().showResults()) {
                    pc.send("SHOW_RESULTS", Map.of("pushId", pushId));
                }
            }
        });
        later(Duration.ofSeconds(cfg.questionIntervalSec()), this::pushCycle);
    }

    private static Map<String, Object> question(String type, int n) {
        String t = "MIX".equals(type) ? List.of("SINGLE", "MULTI", "WORD_CLOUD", "TEXT").get((n - 1) % 4) : type;
        return switch (t) {
            case "SINGLE" -> Map.of("questionId", "LTQ-" + n, "type", t, "mode", "GRADED",
                    "text", "Load test question " + n, "options", options("A", "B", "C", "D"),
                    "correctOptionIds", List.of("o2"));
            case "MULTI" -> Map.of("questionId", "LTQ-" + n, "type", t, "mode", "GRADED",
                    "text", "Pick all that apply " + n, "options", options("A", "B", "C", "D", "E"),
                    "correctOptionIds", List.of("o1", "o3"));
            case "WORD_CLOUD" -> Map.of("questionId", "LTQ-" + n, "type", t, "text", "One word for today " + n);
            default -> Map.of("questionId", "LTQ-" + n, "type", "TEXT", "text", "Your feedback " + n,
                    "maxChars", 180);
        };
    }

    /** Options with ids o1, o2 … as the deck API returns them. */
    private static List<Map<String, String>> options(String... texts) {
        List<Map<String, String>> l = new java.util.ArrayList<>();
        for (int i = 0; i < texts.length; i++) {
            l.add(Map.of("id", "o" + (i + 1), "text", texts[i]));
        }
        return l;
    }

    // ---------------------------------------------------------------- learner behaviour

    private void answer(SimClient c, JsonNode q) {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        String pushId = q.path("pushId").asText();
        int options = q.path("options").size();
        Map<String, Object> data = switch (q.path("type").asText()) {
            case "SINGLE" -> Map.of("pushId", pushId, "choice", List.of("o" + (r.nextInt(options) + 1)));
            case "MULTI" -> Map.of("pushId", pushId, "choice",
                    r.nextBoolean() ? List.of("o1", "o3") : List.of("o" + (r.nextInt(options) + 1)));
            case "WORD_CLOUD" -> Map.of("pushId", pushId, "words", List.of(WORDS[r.nextInt(WORDS.length)]));
            default -> Map.of("pushId", pushId, "text", "Feedback from " + c.userId + " — useful session");
        };
        long t0 = System.nanoTime();
        String requestId = c.send("SUBMIT_ANSWER", data);
        if (requestId != null) {
            c.pending.put(requestId, t0);
            metrics.answersSent.increment();
        }
    }
}
