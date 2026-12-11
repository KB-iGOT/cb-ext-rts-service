package com.igot.cb.websocket;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.WsClient.Client;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

/**
 * A PC who refreshes the page (new socket) gets the questions already asked in SESSION_STATE "questions": status,
 * how many answered, whether results were shown / the answer revealed, and the results. Learners get no history.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"rts.room.pc-wait-timeout=5s", "rts.room.start-on-pc-join=false"})
class QuestionHistoryTest {

    @BeforeAll
    static void needsRedis() {
        Assumptions.assumeTrue(RedisAvailable.up(), "Redis not running on localhost:6379");
    }

    /** Unique per test run: the Redis store keeps keys between runs. */
    final String run = "T" + java.util.UUID.randomUUID().toString().substring(0, 6) + "-";

    @LocalServerPort
    int port;

    @Autowired
    com.igot.cb.websocket.auth.AuthStore authStore;

    @Autowired
    ObjectMapper mapper;

    @Test
    void aRefreshedPcSeesTheQuestionsAlreadyAskedWithTheirResults() throws Exception {
        String room = run + "H1";
        Client pc = connect(room, "meena", "COORDINATOR");
        JsonNode first = pc.next("SESSION_STATE");
        assertEquals(0, first.at("/data/questions").size(), "nothing asked yet");
        pc.send("START_SESSION", Map.of());
        pc.next("START_SESSION_RESULT");
        Client asha = connect(room, "asha", "PARTICIPANT");
        asha.next("SESSION_STATE");

        // Q1: answered, stopped, results shown, answer revealed
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "Q1", "type", "SINGLE", "mode", "GRADED",
                "text", "Pick", "options", SurveyFlowTest.opts("A", "B"), "correctOptionIds", List.of("o2"))));
        String p1 = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p1, "choice", List.of("o2")));
        assertEquals("RECORDED", asha.next("SUBMIT_ANSWER_RESULT").path("status").asText());
        pc.send("STOP_ANSWERS", Map.of("pushId", p1));
        pc.next("STOP_ANSWERS_RESULT");
        pc.send("SHOW_RESULTS", Map.of("pushId", p1));
        pc.next("SHOW_RESULTS_RESULT");
        pc.send("REVEAL_ANSWER", Map.of("pushId", p1));
        pc.next("REVEAL_ANSWER_RESULT");

        // Q2: pushed, still open, nobody answered
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "Q2", "type", "SINGLE", "mode", "POLL",
                "text", "Ready?", "options", SurveyFlowTest.opts("Yes", "No"))));
        String p2 = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");

        // Q1's push is no longer current: refused, and nothing is marked on Q2
        pc.send("SHOW_RESULTS", Map.of("pushId", p1));
        assertEquals("NOT_CURRENT_QUESTION", pc.next("SHOW_RESULTS_RESULT").at("/error/code").asText());
        pc.send("REVEAL_ANSWER", Map.of("pushId", p1));
        assertEquals("NOT_CURRENT_QUESTION", pc.next("REVEAL_ANSWER_RESULT").at("/error/code").asText());
        pc.send("RESUME_ANSWERS", Map.of("pushId", p1));
        assertEquals("NOT_CURRENT_QUESTION", pc.next("RESUME_ANSWERS_RESULT").at("/error/code").asText());

        // the PC refreshes the page
        pc.close();
        asha.next("COORDINATOR_AWAY");
        Client pc2 = connect(room, "meena", "COORDINATOR");
        JsonNode questions = pc2.next("SESSION_STATE").at("/data/questions");
        assertEquals(2, questions.size(), questions.toString());

        JsonNode q1 = questions.get(0);
        assertEquals("Q1", q1.path("questionId").asText(), "oldest push first");
        assertEquals("SINGLE", q1.path("type").asText());
        assertEquals("GRADED", q1.path("mode").asText());
        assertEquals("CLOSED", q1.path("status").asText());
        assertEquals(1, q1.path("pushSeq").asInt());
        assertEquals(p1, q1.path("lastPushId").asText());
        assertEquals(1, q1.path("answeredCount").asInt());
        assertTrue(q1.path("resultsShown").asBoolean());
        assertTrue(q1.path("answerRevealed").asBoolean());
        assertEquals(1, q1.at("/results/total").asInt());
        assertEquals(1, q1.at("/results/counts/o2").asInt());
        assertEquals(0, q1.at("/results/counts/o1").asInt());
        assertTrue(q1.path("pushedOn").asLong() > 0);

        JsonNode q2 = questions.get(1);
        assertEquals("Q2", q2.path("questionId").asText());
        assertEquals("OPEN", q2.path("status").asText(), "the current question");
        assertEquals(p2, q2.path("lastPushId").asText());
        assertEquals(0, q2.path("answeredCount").asInt());
        assertFalse(q2.path("resultsShown").asBoolean());
        assertEquals(0, q2.at("/results/total").asInt());

        // learners get no history
        asha.close();
        pc2.next("PARTICIPANT_LEFT");
        Client asha2 = connect(room, "asha", "PARTICIPANT");
        JsonNode learnerState = asha2.next("SESSION_STATE");
        assertTrue(learnerState.at("/data/questions").isMissingNode() || learnerState.at("/data/questions").isNull());
    }

    private Client connect(String code, String user, String role) {
        return new Client("ws://localhost:" + port + "/ws?pass=" + TestPasses.forRoom(authStore, code, user, role),
                mapper);
    }
}
