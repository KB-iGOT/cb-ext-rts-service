package com.igot.cb.loadgen;

import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * POST  /loadtest/start            {sessions: 1200, learnersPerSession: 10, ...}  start a run
 * PUT   /loadtest/sessions/{count} change the number of concurrent sessions while running
 * PATCH /loadtest/config           change any setting while running (null fields unchanged)
 * POST  /loadtest/stop             end all sessions
 * GET   /loadtest/status           live numbers
 * GET   /loadtest/target-stats     GET /stats of the server under test (fetched by the load generator)
 */
@RestController
@RequestMapping("/loadtest")
public class LoadTestController {

    private final LoadTestRunner runner;

    public LoadTestController(LoadTestRunner runner) {
        this.runner = runner;
    }

    @PostMapping("/start")
    public Map<String, Object> start(@RequestBody(required = false) LoadTestConfig config) {
        return runner.start(config);
    }

    @PutMapping("/sessions/{count}")
    public Map<String, Object> sessions(@PathVariable int count) {
        return runner.scale(count);
    }

    @PatchMapping("/config")
    public Map<String, Object> config(@RequestBody LoadTestConfig patch) {
        return runner.update(patch);
    }

    @PostMapping("/stop")
    public Map<String, Object> stop() {
        return runner.stop();
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return runner.status();
    }

    @GetMapping(value = "/target-stats", produces = "application/json")
    public Mono<String> targetStats() {
        return runner.targetStats();
    }

    @ExceptionHandler({IllegalArgumentException.class, IllegalStateException.class})
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    public Map<String, String> badRequest(RuntimeException e) {
        return Map.of("error", e.getMessage());
    }
}
