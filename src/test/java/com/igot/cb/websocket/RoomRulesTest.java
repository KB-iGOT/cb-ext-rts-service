package com.igot.cb.websocket;

import com.igot.cb.websocket.store.RoomKeys;
import static com.igot.cb.websocket.SurveyFlowTest.opts;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.WsClient.Client;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

/**
 * The room rules of the design (Protocol §17): lobby until Start, an ENDED room never starts again, one answer per
 * question across pushes, option ids, no server timer (STOP reason TIMER from the PC's screen, first STOP wins, 2 s
 * grace), Stage View read-only, and the Kafka events (one per closed question, then the end).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"rts.room.pc-wait-timeout=2s", "rts.kafka.retry-after=1s",
                "rts.pod.heartbeat=500ms"})
class RoomRulesTest {

    @BeforeAll
    static void needsRedis() {
        Assumptions.assumeTrue(RedisAvailable.up(), "Redis not running on localhost:6379");
    }

    final String run = "G" + UUID.randomUUID().toString().substring(0, 6) + "-";

    @LocalServerPort
    int port;

    @Autowired
    com.igot.cb.websocket.auth.AuthStore authStore;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    RecordingEventSender kafka;

    @Test
    void lobbyUntilStartAndAnEndedRoomNeverStartsAgain() throws Exception {
        String g = run + "L";
        Client pc = connect(g, "pc", "COORDINATOR");
        assertEquals("WAITING", pc.next("SESSION_STATE").at("/data/status").asText());
        Client asha = connect(g, "asha", "PARTICIPANT");
        assertEquals("WAITING", asha.next("SESSION_STATE").at("/data/status").asText());
        assertEquals("asha", pc.next("PARTICIPANT_JOINED").at("/data/userId").asText(), "lobby list");
        pc.send("PUSH_QUESTION", single("Q1", "GRADED"));
        assertEquals("NOT_LIVE", pc.next("PUSH_QUESTION_RESULT").at("/error/code").asText(), "no questions before Start");

        pc.send("START_SESSION", Map.of());
        JsonNode started = pc.next("START_SESSION_RESULT");
        assertEquals(RoomKeys.of("do_P1", "B1", "S1", g), started.at("/data/roomId").asText(), "roomId = roomKey");
        asha.next("SESSION_STARTED");
        pc.send("END_SESSION", Map.of());
        pc.next("END_SESSION_RESULT");
        asha.next("SESSION_ENDED");

        Client pc2 = connect(g, "pc", "COORDINATOR");
        assertEquals("ENDED", pc2.next("SESSION_STATE").at("/data/status").asText());
        assertTrue(pc2.closed.await(), "a socket of an ended room is closed");
    }

    @Test
    void oneAnswerPerQuestionAcrossPushesAndEventsGoToKafkaInOrder() throws Exception {
        String g = run + "K";
        String key = "do_P1|B1|S1|" + g;
        Client pc = started(g);
        Client asha = connect(g, "asha", "PARTICIPANT");
        asha.next("SESSION_STATE");
        Client ravi = connect(g, "ravi", "PARTICIPANT");
        ravi.next("SESSION_STATE");

        pc.send("PUSH_QUESTION", single("Q1", "GRADED"));
        String p1 = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p1, "choice", List.of("o2")));
        assertEquals("RECORDED", asha.next("SUBMIT_ANSWER_RESULT").path("status").asText());
        ravi.send("SUBMIT_ANSWER", Map.of("pushId", p1, "choice", List.of("o1")));
        assertEquals("RECORDED", ravi.next("SUBMIT_ANSWER_RESULT").path("status").asText());

        // next question closes Q1: one event with both answers and isCorrect
        pc.send("PUSH_QUESTION", Map.of("questionId", "Q2", "question", Map.of("type", "WORD_CLOUD",
                "text", "One word")));
        pc.next("PUSH_QUESTION_RESULT");
        assertEquals("NEXT_QUESTION", asha.next("ANSWERS_STOPPED").at("/data/reason").asText());
        JsonNode e1 = kafka.await(key, e -> "Q1".equals(e.path("questionId").asText()));
        assertEquals("RTS_QUESTION_RESPONSES", e1.path("eid").asText());
        assertEquals("NEXT", e1.path("closedReason").asText());
        assertEquals("GRADED", e1.path("mode").asText());
        assertEquals(1, e1.path("pushSeq").asInt());
        assertEquals(2, e1.path("responses").size());
        assertEquals("asha", e1.at("/responses/0/userId").asText());
        assertEquals("o2", e1.at("/responses/0/answer/choice/0").asText());
        assertTrue(e1.at("/responses/0/isCorrect").asBoolean());
        assertEquals(false, e1.at("/responses/1/isCorrect").asBoolean());

        // Q1 shown again (Prev): new pushId, but asha already answered Q1
        pc.send("PUSH_QUESTION", single("Q1", "GRADED"));
        JsonNode again = pc.next("PUSH_QUESTION_RESULT");
        assertEquals(2, again.at("/data/pushSeq").asInt());
        String p3 = again.at("/data/pushId").asText();
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p3, "choice", List.of("o1")));
        assertEquals("ALREADY_ANSWERED", asha.next("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        JsonNode st = connect(g, "asha", "PARTICIPANT").next("SESSION_STATE");
        assertEquals("RECORDED", st.at("/data/myAnswer/status").asText());

        // end: the open question's event first (SESSION_END), then RTS_SESSION_ENDED
        pc.send("END_SESSION", Map.of());
        pc.next("END_SESSION_RESULT");
        JsonNode end = kafka.await(key, e -> "RTS_SESSION_ENDED".equals(e.path("eid").asText()));
        assertEquals("ENDED_BY_COORDINATOR", end.path("endReason").asText());
        assertEquals("pc", end.path("endedBy").asText());
        assertEquals(2, end.path("joinedCount").asInt());
        List<JsonNode> all = kafka.of(key);
        JsonNode last = all.get(all.size() - 1);
        assertEquals("RTS_SESSION_ENDED", last.path("eid").asText(), "the end event comes last");
        JsonNode q1again = all.get(all.size() - 2);
        assertEquals("Q1", q1again.path("questionId").asText());
        assertEquals("SESSION_END", q1again.path("closedReason").asText());
        assertEquals(2, q1again.path("pushSeq").asInt());
    }

    @Test
    void timerStopFromThePcScreenFirstStopWinsAndLateAnswersAreRefused() throws Exception {
        String g = run + "T";
        String key = "do_P1|B1|S1|" + g;
        Client pc = started(g);
        Client asha = connect(g, "asha", "PARTICIPANT");
        asha.next("SESSION_STATE");
        Client ravi = connect(g, "ravi", "PARTICIPANT");
        ravi.next("SESSION_STATE");

        // a 1 s countdown: the server closes nothing by itself
        pc.send("PUSH_QUESTION", Map.of("timerSec", 1, "question", Map.of("questionId", "QT", "type", "TEXT",
                "text", "Why?")));
        String p = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        Thread.sleep(1500);
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p, "text", "within the 2 s grace"));
        assertEquals("RECORDED", asha.next("SUBMIT_ANSWER_RESULT").path("status").asText());
        Thread.sleep(2000);
        ravi.send("SUBMIT_ANSWER", Map.of("pushId", p, "text", "too late"));
        assertEquals("ANSWERS_STOPPED", ravi.next("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        assertTrue(asha.in.stream().noneMatch(f -> "ANSWERS_STOPPED".equals(f.path("event").asText())),
                "no server timer");

        // two PC screens reach 0: the first STOP closes, the second has no effect
        pc.send("STOP_ANSWERS", Map.of("pushId", p, "reason", "TIMER"));
        pc.next("STOP_ANSWERS_RESULT");
        assertEquals("TIMER", asha.next("ANSWERS_STOPPED").at("/data/reason").asText());
        pc.send("STOP_ANSWERS", Map.of("pushId", p, "reason", "TIMER"));
        assertEquals("OK", pc.next("STOP_ANSWERS_RESULT").path("status").asText());
        JsonNode e = kafka.await(key, x -> "QT".equals(x.path("questionId").asText()));
        assertEquals("TIMER", e.path("closedReason").asText());
        assertEquals(1, e.path("responses").size());
        assertTrue(e.at("/responses/0/isCorrect").isNull(), "TEXT is never graded");
        Thread.sleep(500);
        assertEquals(1, kafka.of(key).size(), "one event: the second STOP did nothing");
    }

    @Test
    void stageViewIsReadOnlyAndIsNotAPc() throws Exception {
        String g = run + "S";
        Client pc = started(g);
        Client asha = connect(g, "asha", "PARTICIPANT");
        asha.next("SESSION_STATE");
        Client stage = connectRaw("pass=" + TestPasses.forIds(authStore, "do_P1", "B1", "S1", g, "pc",
                "COORDINATOR", "STAGE"));
        JsonNode st = stage.next("SESSION_STATE");
        assertEquals("STAGE", st.at("/data/view").asText());
        assertEquals("LIVE", st.at("/data/status").asText());
        stage.send("PUSH_QUESTION", single("Q1", "POLL"));
        assertEquals("FORBIDDEN", stage.next("PUSH_QUESTION_RESULT").at("/error/code").asText());
        stage.send("PING", Map.of());
        stage.next("PONG");

        pc.send("PUSH_QUESTION", single("Q1", "POLL"));
        pc.next("PUSH_QUESTION_RESULT");
        assertEquals(p0(stage.next("LIVE_STATS")), "P-1", "sees the PC's live numbers");

        // the PC drops: only Stage View is left, so the room pauses
        pc.close();
        asha.next("COORDINATOR_AWAY");
        // Stage View closing never ends the room
        stage.close();
        Client pc2 = connect(g, "pc", "COORDINATOR");
        assertEquals("LIVE", pc2.next("SESSION_STATE").at("/data/status").asText());
        asha.next("COORDINATOR_BACK");
    }

    @Test
    void kafkaDownEventsWaitInRedisAndArriveLaterInOrder() throws Exception {
        String g = run + "D";
        String key = "do_P1|B1|S1|" + g;
        Client pc = started(g);
        Client asha = connect(g, "asha", "PARTICIPANT");
        asha.next("SESSION_STATE");
        kafka.down = true;
        try {
            pc.send("PUSH_QUESTION", single("Q1", "GRADED"));
            String p = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
            asha.next("QUESTION_PUSHED");
            asha.send("SUBMIT_ANSWER", Map.of("pushId", p, "choice", List.of("o2")));
            asha.next("SUBMIT_ANSWER_RESULT");
            pc.send("END_SESSION", Map.of());
            pc.next("END_SESSION_RESULT");
            asha.next("SESSION_ENDED");
            Thread.sleep(1500);
            assertTrue(kafka.of(key).isEmpty(), "nothing acknowledged while Kafka is down");
        } finally {
            kafka.down = false;
        }
        // the retry loop (any pod, every heartbeat) sends them, the question before the end
        kafka.await(key, e -> "RTS_SESSION_ENDED".equals(e.path("eid").asText()));
        List<JsonNode> all = kafka.of(key);
        assertEquals(2, all.size(), all.toString());
        assertEquals("Q1", all.get(0).path("questionId").asText());
        assertEquals("SESSION_END", all.get(0).path("closedReason").asText());
        assertEquals(1, all.get(0).path("responses").size(), "the answer was kept in Redis");
        assertEquals("RTS_SESSION_ENDED", all.get(1).path("eid").asText());
    }

    @Test
    void questionValidation() throws Exception {
        Client pc = started(run + "V");
        String[] twentyOne = new String[21];
        java.util.Arrays.setAll(twentyOne, i -> String.valueOf(i + 1));
        Map<String, Object> nine = Map.of("questionId", "Q9", "type", "SINGLE", "text", "Too many",
                "options", opts(twentyOne));
        Map<String, Object> pollWithAnswer = Map.of("questionId", "Q8", "type", "SINGLE", "mode", "POLL",
                "text", "?", "options", opts("A", "B"), "correctOptionIds", List.of("o1"));
        Map<String, Object> singleTwoCorrect = Map.of("questionId", "Q7", "type", "SINGLE", "text", "?",
                "options", opts("A", "B"), "correctOptionIds", List.of("o1", "o2"));
        Map<String, Object> longText = Map.of("questionId", "Q6", "type", "TEXT", "text", "?", "maxChars", 301);
        Map<String, Object> noId = Map.of("type", "TEXT", "text", "?");
        for (Map<String, Object> q : List.of(nine, pollWithAnswer, singleTwoCorrect, longText, noId)) {
            pc.send("PUSH_QUESTION", Map.of("question", q));
            assertEquals("BAD_MESSAGE", pc.next("PUSH_QUESTION_RESULT").at("/error/code").asText(), q.toString());
        }
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "QW", "type", "WORD_CLOUD", "text", "?")));
        String p = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        Client asha = connect(run + "V", "asha", "PARTICIPANT");
        assertEquals(20, asha.next("SESSION_STATE").at("/data/currentPush/maxChars").asInt());
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p, "words", List.of("a", "b", "c", "d")));
        assertEquals("INVALID_ANSWER", asha.next("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p, "words", List.of("Growth ", "x".repeat(21))));
        assertEquals("INVALID_ANSWER", asha.next("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p, "words", List.of("Growth ", "learning")));
        assertEquals("RECORDED", asha.next("SUBMIT_ANSWER_RESULT").path("status").asText());
    }

    // ---------------------------------------------------------------- helpers

    private static String p0(JsonNode liveStats) {
        return liveStats.at("/data/pushId").asText();
    }

    private static Map<String, Object> single(String questionId, String mode) {
        Map<String, Object> q = new java.util.HashMap<>(Map.of("questionId", questionId, "type", "SINGLE",
                "mode", mode, "text", "Pick", "options", opts("A", "B", "C")));
        if ("GRADED".equals(mode)) {
            q.put("correctOptionIds", List.of("o2"));
        }
        return Map.of("question", q);
    }

    private Client started(String g) throws Exception {
        Client pc = connect(g, "pc", "COORDINATOR");
        pc.next("SESSION_STATE");
        pc.send("START_SESSION", Map.of());
        pc.next("START_SESSION_RESULT");
        return pc;
    }

    private Client connect(String g, String user, String role) {
        return connectRaw("pass=" + TestPasses.forIds(authStore, "do_P1", "B1", "S1", g, user, role, null));
    }

    private Client connectRaw(String query) {
        return new Client("ws://localhost:" + port + "/ws?" + query, mapper);
    }
}
