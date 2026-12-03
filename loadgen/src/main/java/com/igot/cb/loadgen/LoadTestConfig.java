package com.igot.cb.loadgen;

import java.util.List;

/**
 * Load test settings. Every field may be changed while a run is in progress (PATCH /loadtest/config); a null
 * field in a patch keeps the current value. One session = 1 PC + learnersPerSession learners, each its own socket
 * (199 learners + 1 PC = the 200 cap of cb-ext-rts-service).
 */
public record LoadTestConfig(
        /** one URL, or several comma-separated (pods); sockets are spread across them by user id */
        String targetWsUrl,
        String targetHttpUrl,
        /** dev = identity in the query string (the only mode cb-ext-rts-service supports) */
        String authMode,
        Integer sessions,
        Integer learnersPerSession,
        /** new sockets opened per second across the whole run (ramp-up and scale-up) */
        Integer connectRatePerSec,
        Integer questionIntervalSec,
        /** answers come in during this window after a push; then the PC stops answers */
        Integer answerWindowSec,
        Double answerProbability,
        /** SINGLE, MULTI, TEXT, WORD_CLOUD or MIX */
        String questionType,
        Boolean showResults,
        /** spread first pushes over one interval so sessions don't all push in the same second */
        Boolean staggerPushes,
        /** PC waits this long after connecting before START_SESSION, so learners join while WAITING */
        Integer startAfterSec,
        String codePrefix,
        /** local source IPs for client sockets (e.g. 127.0.0.2..) to get past ~28k ports per source IP */
        List<String> sourceAddresses) {

    public static LoadTestConfig defaults() {
        return new LoadTestConfig("ws://localhost:8080/ws", "http://localhost:8080", "dev", 10, 199, 500, 30,
                10, 0.95, "MIX", true, true, 5, "LT", List.of());
    }

    public LoadTestConfig merge(LoadTestConfig p) {
        if (p == null) {
            return this;
        }
        return new LoadTestConfig(
                p.targetWsUrl != null ? p.targetWsUrl : targetWsUrl,
                p.targetHttpUrl != null ? p.targetHttpUrl : targetHttpUrl,
                p.authMode != null ? p.authMode : authMode,
                p.sessions != null ? p.sessions : sessions,
                p.learnersPerSession != null ? p.learnersPerSession : learnersPerSession,
                p.connectRatePerSec != null ? p.connectRatePerSec : connectRatePerSec,
                p.questionIntervalSec != null ? p.questionIntervalSec : questionIntervalSec,
                p.answerWindowSec != null ? p.answerWindowSec : answerWindowSec,
                p.answerProbability != null ? p.answerProbability : answerProbability,
                p.questionType != null ? p.questionType : questionType,
                p.showResults != null ? p.showResults : showResults,
                p.staggerPushes != null ? p.staggerPushes : staggerPushes,
                p.startAfterSec != null ? p.startAfterSec : startAfterSec,
                p.codePrefix != null ? p.codePrefix : codePrefix,
                p.sourceAddresses != null ? p.sourceAddresses : sourceAddresses);
    }

    public void validate() {
        require(sessions >= 0 && sessions <= 100_000, "sessions must be 0-100000");
        require(learnersPerSession >= 0 && learnersPerSession <= 1000, "learnersPerSession must be 0-1000");
        require(connectRatePerSec >= 1, "connectRatePerSec must be >= 1");
        require(questionIntervalSec >= 1, "questionIntervalSec must be >= 1");
        require(answerWindowSec >= 1 && answerWindowSec < questionIntervalSec + 1,
                "answerWindowSec must be >= 1 and not longer than questionIntervalSec");
        require(answerProbability >= 0 && answerProbability <= 1, "answerProbability must be 0-1");
        require("dev".equals(authMode), "authMode must be dev");
        require(List.of("SINGLE", "MULTI", "TEXT", "WORD_CLOUD", "MIX").contains(questionType),
                "questionType must be SINGLE, MULTI, TEXT, WORD_CLOUD or MIX");
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }
}
