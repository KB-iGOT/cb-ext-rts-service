package com.igot.cb.rtsapi.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.igot.cb.rtsapi.auth.RequestUser;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import reactor.core.publisher.Mono;

/** One log line per call: level by outcome, ids and result counts, no unsafe values. */
class ApiCallLogTest {

    final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    final Logger logger = (Logger) LoggerFactory.getLogger(ApiCallLog.class);
    final Mono<RequestUser> caller = Mono.just(new RequestUser("cc1", "CC One", List.of("CONTENT_CREATOR")));

    @BeforeEach
    void attach() {
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void detach() {
        logger.detachAppender(appender);
    }

    ILoggingEvent only() {
        assertEquals(1, appender.list.size(), appender.list.toString());
        return appender.list.get(0);
    }

    @Test
    void successIsOneInfoLineWithIdsAndCounts() {
        ResponseEntity<Map<String, Object>> r = ApiCallLog.run("api.rts.group.read", "m-1",
                ApiCallLog.ids("programId", "do_100", "rtsQuestionGroupId", "do_9", "sessionId", null), caller,
                u -> Mono.just(Map.of("rtsQuestionGroupId", "do_9", "questionCount", 3, "questions", List.of("q"))))
                .block(Duration.ofSeconds(5));
        assertEquals(200, r.getStatusCode().value());
        ILoggingEvent e = only();
        assertEquals(Level.INFO, e.getLevel());
        String line = e.getFormattedMessage();
        assertTrue(line.startsWith("RTS api=api.rts.group.read msgid=m-1 user=cc1 programId=do_100 rtsQuestionGroupId=do_9 "),
                line);
        assertTrue(line.contains("questionCount=3 status=200 ms="), line);
        assertFalse(line.contains("questions="), "lists and content are never logged");
        assertFalse(line.contains("sessionId"), "absent ids are left out");
    }

    @Test
    void callerErrorIsWarnWithCodeAndMessage() {
        ResponseEntity<Map<String, Object>> r = ApiCallLog.run("api.rts.group.update", "m-2",
                ApiCallLog.ids("programId", "do_100"), caller,
                u -> Mono.error(new RtsApiException(HttpStatus.CONFLICT, "RTS_CONFLICT", "changed\nafter")))
                .block(Duration.ofSeconds(5));
        assertEquals(409, r.getStatusCode().value());
        ILoggingEvent e = only();
        assertEquals(Level.WARN, e.getLevel());
        assertTrue(e.getFormattedMessage().contains("status=409 err=RTS_CONFLICT errmsg=\"changed after\""),
                e.getFormattedMessage());
    }

    @Test
    void noTokenIsWarnWithoutUserAndServerErrorIsError() {
        ApiCallLog.run("api.rts.group.search", "m-3", ApiCallLog.ids(), Mono.error(RtsApiException.unauthorized()),
                u -> Mono.just(Map.of())).block(Duration.ofSeconds(5));
        ILoggingEvent e = only();
        assertEquals(Level.WARN, e.getLevel());
        assertTrue(e.getFormattedMessage().contains("user=- status=401"), e.getFormattedMessage());

        appender.list.clear();
        ApiCallLog.run("api.rts.group.search", "m-4", ApiCallLog.ids(), caller,
                u -> Mono.error(RtsApiException.tryAgain())).block(Duration.ofSeconds(5));
        assertEquals(Level.ERROR, only().getLevel());
    }

    @Test
    void valuesThatAreNotIdsAreNotLogged() {
        assertEquals("do_100", ApiCallLog.safe("do_100"));
        assertEquals("<invalid>", ApiCallLog.safe("do_1\nRTS api=fake"));
        assertEquals("<invalid>", ApiCallLog.safe("x' OR 1=1"));
        assertEquals("-", ApiCallLog.safe(null));
    }
}
