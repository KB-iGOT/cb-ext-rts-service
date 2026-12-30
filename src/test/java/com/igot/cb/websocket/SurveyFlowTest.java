package com.igot.cb.websocket;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Map;
import com.igot.cb.websocket.WsClient.Client;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

/** The whole survey over real sockets: wait, start, push, answer, stop, results, reveal, PC drop, end. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"rts.room.pc-wait-timeout=2s", "rts.room.max-participants=2", "rts.room.start-on-pc-join=false"})
class SurveyFlowTest {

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
    void fullSurvey() throws Exception {
        Client asha = connect(run + "S1", "asha", "PARTICIPANT");
        assertEquals("WAITING", asha.next("SESSION_STATE").at("/data/status").asText());

        Client pc = connect(run + "S1", "meena", "COORDINATOR");
        pc.next("SESSION_STATE");
        pc.send("START_SESSION", Map.of());
        assertTrue(pc.next("START_SESSION_RESULT").at("/data/created").asBoolean());
        asha.next("SESSION_STARTED");

        Client ravi = connect(run + "S1", "ravi", "PARTICIPANT");
        assertEquals("LIVE", ravi.next("SESSION_STATE").at("/data/status").asText());
        JsonNode joined = pc.next("PARTICIPANT_JOINED");
        assertEquals("ravi", joined.at("/data/userId").asText());
        assertEquals("ravi", joined.at("/data/name").asText());
        assertTrue(joined.at("/data/pod").isTextual(), "PC is told which pod the learner joined");
        assertEquals(2, joined.at("/data/connected").asInt());
        Client third = connect(run + "S1", "third", "PARTICIPANT");
        assertEquals("PARTICIPANT_LIMIT_REACHED", third.next("ERROR").at("/error/code").asText());

        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "Q1", "type", "SINGLE", "mode", "GRADED",
                "text", "Pick", "options", opts("A", "B", "C"), "correctOptionIds", List.of("o2"))));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        JsonNode q = asha.next("QUESTION_PUSHED");
        assertEquals(pushId, q.at("/data/pushId").asText());
        assertTrue(q.at("/data/correctOptionIds").isMissingNode(), "learners must not see the correct answer");
        assertEquals("o1", q.at("/data/options/0/id").asText());
        ravi.next("QUESTION_PUSHED");

        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o2")));
        assertEquals("RECORDED", asha.next("SUBMIT_ANSWER_RESULT").path("status").asText());
        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o1")));
        assertEquals("ALREADY_ANSWERED", asha.next("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        ravi.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o7")));
        assertEquals("INVALID_ANSWER", ravi.next("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        asha.send("START_SESSION", Map.of());
        assertEquals("FORBIDDEN", asha.next("START_SESSION_RESULT").at("/error/code").asText());

        JsonNode delivery = pc.next("PUSH_DELIVERY");
        assertEquals(2, delivery.at("/data/delivered").asInt());

        pc.send("STOP_ANSWERS", Map.of("pushId", pushId));
        assertEquals(1, pc.next("STOP_ANSWERS_RESULT").at("/data/answered").asInt());
        assertEquals("BY_COORDINATOR", ravi.next("ANSWERS_STOPPED").at("/data/reason").asText());
        ravi.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o3")));
        assertEquals("ANSWERS_STOPPED", ravi.next("SUBMIT_ANSWER_RESULT").at("/error/code").asText());

        pc.send("SHOW_RESULTS", Map.of("pushId", pushId));
        JsonNode results = asha.next("RESULTS_SHOWN");
        assertEquals(1, results.at("/data/counts/o2").asInt());
        assertEquals(0, results.at("/data/counts/o1").asInt());
        pc.send("REVEAL_ANSWER", Map.of("pushId", pushId));
        assertEquals("o2", asha.next("ANSWER_REVEALED").at("/data/correctOptionIds/0").asText());

        // a reconnecting learner sees the question and that they already answered
        asha.close();
        pc.next("PARTICIPANT_LEFT");
        Client asha2 = connect(run + "S1", "asha", "PARTICIPANT");
        JsonNode state = asha2.next("SESSION_STATE");
        assertEquals("RECORDED", state.at("/data/myAnswer/status").asText());

        // PC network loss pauses; reconnect resumes
        pc.close();
        asha2.next("COORDINATOR_AWAY");
        Client pc2 = connect(run + "S1", "meena", "COORDINATOR");
        assertEquals("LIVE", pc2.next("SESSION_STATE").at("/data/status").asText());
        asha2.next("COORDINATOR_BACK");

        pc2.send("END_SESSION", Map.of());
        pc2.next("END_SESSION_RESULT");
        assertEquals("ENDED_BY_COORDINATOR", asha2.next("SESSION_ENDED").at("/data/reason").asText());
        assertTrue(asha2.closed.await(), "learner socket closed after SESSION_ENDED");
    }

    @Test
    void appHeartbeatIsAnsweredWithPongByLearnerAndPc() throws Exception {
        Client l = connect(run + "S9", "hb-l", "PARTICIPANT");
        l.next("SESSION_STATE");
        l.send("PING", Map.of());
        assertTrue(l.next("PONG").has("ts"));
        Client pc = connect(run + "S9", "hb-pc", "COORDINATOR");
        pc.next("SESSION_STATE");
        pc.send("PING", Map.of());
        pc.next("PONG");
    }

    @Test
    void pausedSurveyEndsWhenPcDoesNotReturn() throws Exception {
        Client l = connect(run + "S2", "l1", "PARTICIPANT");
        // in the room before the PC starts it, else it gets SESSION_STATE LIVE instead of SESSION_STARTED
        assertEquals("WAITING", l.next("SESSION_STATE").at("/data/status").asText());
        Client pc = connect(run + "S2", "pc", "COORDINATOR");
        pc.send("START_SESSION", Map.of());
        l.next("SESSION_STARTED");
        pc.close();
        l.next("COORDINATOR_AWAY");
        assertEquals("COORDINATOR_TIMEOUT", l.next("SESSION_ENDED").at("/data/reason").asText());
    }

    @Test
    void learnerBackAfterDropSeesResultsAndAnswerShownWhileAway() throws Exception {
        Client asha = connect(run + "S3", "asha", "PARTICIPANT");
        Client pc = connect(run + "S3", "pc", "COORDINATOR");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "Q1", "type", "SINGLE", "text", "Pick",
                "options", opts("A", "B"), "correctOptionIds", List.of("o2"))));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o2")));
        asha.next("SUBMIT_ANSWER_RESULT");

        // asha drops; meanwhile the PC shows the results and reveals the answer
        asha.close();
        pc.next("PARTICIPANT_LEFT");
        pc.send("SHOW_RESULTS", Map.of("pushId", pushId));
        pc.next("SHOW_RESULTS_RESULT");
        pc.send("REVEAL_ANSWER", Map.of("pushId", pushId));
        pc.next("REVEAL_ANSWER_RESULT");

        JsonNode cp = connect(run + "S3", "asha", "PARTICIPANT").next("SESSION_STATE").at("/data/currentPush");
        assertEquals(pushId, cp.path("pushId").asText());
        assertTrue(cp.path("resultsShown").asBoolean());
        assertEquals(1, cp.at("/results/total").asInt());
        assertEquals(1, cp.at("/results/counts/o2").asInt());
        assertTrue(cp.path("answerRevealed").asBoolean());
        assertEquals("o2", cp.at("/correctOptionIds/0").asText());

        // a PC that reconnects gets the shown results too
        pc.close();
        JsonNode pcp = connect(run + "S3", "pc", "COORDINATOR").next("SESSION_STATE").at("/data/currentPush");
        assertEquals(1, pcp.at("/results/counts/o2").asInt());
    }

    @Test
    void pcBackAfterDropSeesLearnersAndTextAnswersOfTheCurrentQuestion() throws Exception {
        Client asha = connect(run + "S6", "asha", "PARTICIPANT");
        Client ravi = connect(run + "S6", "ravi", "PARTICIPANT");
        Client pc = connect(run + "S6", "pc", "COORDINATOR");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "QT", "type", "TEXT",
                "text", "One thing to improve?")));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "text", "More examples"));
        asha.next("SUBMIT_ANSWER_RESULT");
        pc.next("LIVE_TEXT_ANSWERS");

        // the PC drops; meanwhile ravi leaves
        pc.close();
        asha.next("COORDINATOR_AWAY");
        ravi.close();
        assertTrue(ravi.closed.await());
        Thread.sleep(300);

        JsonNode d = connect(run + "S6", "pc", "COORDINATOR").next("SESSION_STATE").path("data");
        assertEquals(2, d.path("participants").size());
        assertEquals("asha", d.at("/participants/0/userId").asText());
        assertTrue(d.at("/participants/0/connected").asBoolean());
        assertEquals("ravi", d.at("/participants/1/userId").asText());
        assertFalse(d.at("/participants/1/connected").asBoolean(), "ravi left while the PC was away");
        assertEquals(1, d.at("/currentPush/textAnswers").size());
        assertEquals("asha", d.at("/currentPush/textAnswers/0/name").asText());
        assertEquals("More examples", d.at("/currentPush/textAnswers/0/text").asText());

        // learners get neither the list nor other people's answers
        asha.close();
        JsonNode l = connect(run + "S6", "asha", "PARTICIPANT").next("SESSION_STATE").path("data");
        assertTrue(l.path("participants").isMissingNode());
        assertTrue(l.at("/currentPush/textAnswers").isMissingNode());
    }

    /**
     * The PC's "Who responded" panel: ANSWER_RECEIVED {userId, name, answeredOn, choice, isCorrect} per recorded answer,
     * to the PC's controls only (not Stage View, not learners); after a refresh the same learners come in
     * SESSION_STATE.currentPush.responderGroups, grouped by option (oldest first in each group).
     */
    @Test
    void pcSeesWhoAnsweredAndWhenAlsoAfterARefresh() throws Exception {
        String g = run + "S7";
        Client asha = connect(g, "asha", "PARTICIPANT");
        Client ravi = connect(g, "ravi", "PARTICIPANT");
        Client pc = connect(g, "pc", "COORDINATOR");
        Client stage = connectRaw("/ws?pass=" + TestPasses.forIds(authStore, "do_P1", "B1", "S1", g, "pc",
                "COORDINATOR", "STAGE"));
        stage.next("SESSION_STATE");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");
        ravi.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "QR", "type", "MULTI", "mode", "GRADED",
                "text", "Pick", "options", opts("A", "B", "C"), "correctOptionIds", List.of("o1", "o2"))));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        ravi.next("QUESTION_PUSHED");

        long before = System.currentTimeMillis();
        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o2", "o1")));
        asha.next("SUBMIT_ANSWER_RESULT");
        JsonNode first = pc.next("ANSWER_RECEIVED").path("data");
        assertTrue(first.path("answeredOn").asLong() >= before, "answer time in epoch ms");
        assertEquals(List.of("asha", "asha", "QR", pushId, "[\"o2\",\"o1\"]", "[\"B\",\"A\"]", "true"),
                List.of(first.path("userId").asText(), first.path("name").asText(), first.path("questionId").asText(),
                        first.path("pushId").asText(), first.path("choice").toString(),
                        first.path("choiceLabels").toString(), first.path("isCorrect").asText()),
                "who, which push, what they chose (ids and letters, as chosen), correct");

        Thread.sleep(20);
        ravi.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o2")));
        ravi.next("SUBMIT_ANSWER_RESULT");
        JsonNode second = pc.next("ANSWER_RECEIVED").path("data");
        assertEquals("ravi false", second.path("userId").asText() + " " + second.path("isCorrect").asText(),
                "multiple choice: exactly the correct options");

        // Stage View (projector) and learners never get it
        Thread.sleep(500);
        for (Client c : new Client[] {stage, asha, ravi}) {
            assertTrue(c.in.stream().noneMatch(f -> "ANSWER_RECEIVED".equals(f.path("event").asText())));
        }

        // after a refresh the PC gets the list again, oldest first; Stage View and learners don't
        pc.close();
        asha.next("COORDINATOR_AWAY");
        JsonNode cp = connect(g, "pc", "COORDINATOR").next("SESSION_STATE").at("/data/currentPush");
        assertTrue(cp.path("responders").isMissingNode(), "choice questions: grouped");
        assertEquals("[\"A\",\"B\"]", cp.path("correctLabels").toString());
        JsonNode groups = cp.path("responderGroups");
        List<String> summary = new java.util.ArrayList<>();
        groups.forEach(gr -> {
            List<String> who = new java.util.ArrayList<>();
            gr.path("respondents").forEach(r -> who.add(r.path("userId").asText() + ":" + r.path("choiceLabels")));
            summary.add(gr.path("outcome").asText() + " " + gr.path("count").asInt() + " " + who);
        });
        // graded: Correct / Incorrect, oldest first, each learner with the letters they chose
        assertEquals(List.of("CORRECT 1 [asha:[\"B\",\"A\"]]", "INCORRECT 1 [ravi:[\"B\"]]"), summary);
        assertEquals(first.path("answeredOn").asLong(), groups.at("/0/respondents/0/answeredOn").asLong());
        assertEquals("asha", groups.at("/0/respondents/0/name").asText());
        stage.close();
        JsonNode sv = connectRaw("/ws?pass=" + TestPasses.forIds(authStore, "do_P1", "B1", "S1", g, "pc",
                "COORDINATOR", "STAGE")).next("SESSION_STATE").at("/data/currentPush");
        assertTrue(sv.path("responderGroups").isMissingNode());
        assertTrue(sv.path("responders").isMissingNode());
        asha.close();
        JsonNode lv = connect(g, "asha", "PARTICIPANT").next("SESSION_STATE").at("/data/currentPush");
        assertTrue(lv.path("responderGroups").isMissingNode());
        assertTrue(lv.path("responders").isMissingNode());
    }

    @Test
    void learnerNotShownBeforeResultsOrReveal() throws Exception {
        Client asha = connect(run + "S4", "asha", "PARTICIPANT");
        Client pc = connect(run + "S4", "pc", "COORDINATOR");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "Q1", "type", "SINGLE", "text", "Pick",
                "options", opts("A", "B"), "correctOptionIds", List.of("o2"))));
        pc.next("PUSH_QUESTION_RESULT");
        JsonNode cp = connect(run + "S4", "ravi", "PARTICIPANT").next("SESSION_STATE").at("/data/currentPush");
        assertFalse(cp.path("resultsShown").asBoolean());
        assertTrue(cp.path("results").isMissingNode(), "no results before the PC shows them");
        assertTrue(cp.path("correctOptionIds").isMissingNode(), "no correct answer before reveal");
    }

    @Test
    void closingOneOfTwoTabsIsNotALeave() throws Exception {
        Client pc = connect(run + "S5", "pc", "COORDINATOR");
        pc.send("START_SESSION", Map.of());
        pc.next("START_SESSION_RESULT");
        Client tab1 = connect(run + "S5", "asha", "PARTICIPANT");
        tab1.next("SESSION_STATE");
        Client tab2 = connect(run + "S5", "asha", "PARTICIPANT");
        tab2.next("SESSION_STATE");

        tab1.close();
        assertTrue(tab1.closed.await());
        Thread.sleep(500);
        assertTrue(pc.in.stream().noneMatch(f -> "PARTICIPANT_LEFT".equals(f.path("event").asText())),
                "asha still has a tab open: not reported as left");

        tab2.close();
        JsonNode left = pc.next("PARTICIPANT_LEFT");
        assertEquals("asha", left.at("/data/userId").asText());
        assertEquals(0, left.at("/data/connected").asInt());
    }

    // ---------------------------------------------------------------- tiny client

    /** Word cloud: ANSWER_RECEIVED has the words; after a refresh a flat responders list with each learner's words. */
    @Test
    void pcSeesEachLearnersWordsInAWordCloud() throws Exception {
        String g = run + "S11";
        Client asha = connect(g, "asha", "PARTICIPANT");
        Client ravi = connect(g, "ravi", "PARTICIPANT");
        Client pc = connect(g, "pc", "COORDINATOR");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");
        ravi.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "QW", "type", "WORD_CLOUD",
                "text", "One word")));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        ravi.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "words", List.of("Seva", " seva ", "Patience")));
        asha.next("SUBMIT_ANSWER_RESULT");
        JsonNode received = pc.next("ANSWER_RECEIVED").path("data");
        assertEquals("[\"Seva\",\"seva\",\"Patience\"]", received.path("words").toString(), "as typed");
        assertTrue(received.path("choice").isMissingNode());
        ravi.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "words", List.of("SEVA", "New   Delhi")));
        ravi.next("SUBMIT_ANSWER_RESULT");
        pc.next("ANSWER_RECEIVED");
        pc.send("SHOW_RESULTS", Map.of("pushId", pushId));
        // as the reports count them: case and spaces ignored, once per learner, shown as first written
        assertEquals("[[\"Seva\",2],[\"Patience\",1],[\"New Delhi\",1]]",
                pc.next("RESULTS_SHOWN").at("/data/top").toString());
        pc.close();
        asha.next("COORDINATOR_AWAY");
        JsonNode cp = connect(g, "pc", "COORDINATOR").next("SESSION_STATE").at("/data/currentPush");
        assertTrue(cp.path("responderGroups").isMissingNode());
        assertEquals("asha", cp.at("/responders/0/name").asText());
        assertEquals("Patience", cp.at("/responders/0/words/2").asText());
    }

    @Test
    void learnersSeeTheOpenEndedAnswersWithoutNamesOnceRevealedAlsoInTheResults() throws Exception {
        String g = run + "S12";
        Client asha = connect(g, "asha", "PARTICIPANT");
        Client pc = connect(g, "pc", "COORDINATOR");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "QT", "type", "TEXT", "text", "Why?")));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "text", "Listen first"));
        asha.next("SUBMIT_ANSWER_RESULT");

        // the PC shows the results, then reveals: the count only, then the answers (also in the results again)
        pc.send("SHOW_RESULTS", Map.of("pushId", pushId));
        assertTrue(asha.next("RESULTS_SHOWN").at("/data/answers").isMissingNode(), "not before the reveal");
        pc.send("REVEAL_ANSWER", Map.of("pushId", pushId));
        assertEquals("[{\"text\":\"Listen first\"}]", asha.next("ANSWER_REVEALED").at("/data/answers").toString());
        JsonNode results = asha.next("RESULTS_SHOWN").path("data");
        assertEquals("[{\"text\":\"Listen first\"}]", results.path("answers").toString(), "no names");
        assertEquals(1, results.path("total").asInt());

        asha.close();
        JsonNode cp = connect(g, "asha", "PARTICIPANT").next("SESSION_STATE").at("/data/currentPush");
        assertEquals("Listen first", cp.at("/results/answers/0/text").asText(), "after a refresh too");
        assertEquals("Listen first", cp.at("/answers/0/text").asText());
    }

    /** KB-16819: a co-trainer's Deck follows the question the PC pushed and sees the answers to it. */
    @Test
    void aCoTrainersDeckFollowsTheQuestionThePcPushedAndStageViewNeverGetsTheAnswer() throws Exception {
        String g = run + "S14";
        Client pc = connect(g, "pc", "COORDINATOR");
        Client coTrainer = connect(g, "ct", "COORDINATOR");
        Client stage = connectRaw("/ws?pass=" + TestPasses.forIds(authStore, "do_P1", "B1", "S1", g, "tr",
                "COORDINATOR", "STAGE"));
        Client asha = connect(g, "asha", "PARTICIPANT");
        coTrainer.next("SESSION_STATE");
        stage.next("SESSION_STATE");
        pc.send("START_SESSION", Map.of());
        coTrainer.next("SESSION_STARTED"); // out of the lobby too
        asha.next("SESSION_STARTED");

        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "QC", "type", "SINGLE", "mode", "GRADED",
                "text", "Pick", "options", opts("A", "B"), "correctOptionIds", List.of("o1"))));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        JsonNode deck = coTrainer.next("QUESTION_PUSHED").path("data");
        assertEquals(pushId, deck.path("pushId").asText());
        assertEquals("[\"o1\"]", deck.path("correctOptionIds").toString(), "the Deck has the answer");
        for (Client watcher : new Client[] {stage, asha}) {
            JsonNode seen = watcher.next("QUESTION_PUSHED").path("data");
            assertEquals(pushId, seen.path("pushId").asText());
            assertTrue(seen.path("correctOptionIds").isMissingNode(), "Stage View and learners: never the answer");
        }

        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o1")));
        asha.next("SUBMIT_ANSWER_RESULT");
        assertEquals(pushId, coTrainer.next("ANSWER_RECEIVED").at("/data/pushId").asText(), "and its answers");
        Thread.sleep(300);
        assertEquals(0, stage.in.stream().filter(f -> "QUESTION_PUSHED".equals(f.path("event").asText())).count(),
                "Stage View: no second copy (the coordinators')");
    }

    /** KB-16828: results shown, hidden again (also after a refresh and in the PC's history), then shown again. */
    @Test
    void thePcHidesTheResultsAgainAndLearnersAlsoSeeThemHiddenAfterARefresh() throws Exception {
        String g = run + "S15";
        Client asha = connect(g, "asha", "PARTICIPANT");
        Client pc = connect(g, "pc", "COORDINATOR");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "QH", "type", "SINGLE", "mode", "POLL",
                "text", "Pick", "options", opts("A", "B"))));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o1")));
        asha.next("SUBMIT_ANSWER_RESULT");

        pc.send("SHOW_RESULTS", Map.of("pushId", pushId));
        asha.next("RESULTS_SHOWN");
        pc.send("HIDE_RESULTS", Map.of("pushId", pushId));
        assertEquals(pushId, pc.next("HIDE_RESULTS_RESULT").at("/data/pushId").asText());
        assertEquals(pushId, asha.next("RESULTS_HIDDEN").at("/data/pushId").asText());

        JsonNode cp = connect(g, "asha", "PARTICIPANT").next("SESSION_STATE").at("/data/currentPush");
        assertFalse(cp.path("resultsShown").asBoolean(), "hidden after a refresh too");
        assertTrue(cp.path("results").isMissingNode() || cp.path("results").isNull()
                || cp.path("results").isEmpty(), "no results");
        JsonNode state = connect(g, "pc", "COORDINATOR").next("SESSION_STATE").path("data");
        assertFalse(state.at("/currentPush/resultsShown").asBoolean());
        assertFalse(state.at("/questions/0/resultsShown").asBoolean(), "and in the PC's question history");

        pc.send("SHOW_RESULTS", Map.of("pushId", pushId));
        assertEquals(1, asha.next("RESULTS_SHOWN").at("/data/total").asInt(), "shown again");
    }

    @Test
    void theProgramCoordinatorAlsoTakesPartAsALearnerWithTheSameAccount() throws Exception {
        String g = run + "S13";
        Client pc = connect(g, "pc", "COORDINATOR");
        // the same user from the learner portal (#14 JOIN with joinAs PARTICIPANT gives a PARTICIPANT pass)
        Client pcAsLearner = connect(g, "pc", "PARTICIPANT");
        assertEquals("PARTICIPANT", pcAsLearner.next("SESSION_STATE").at("/data/role").asText());
        pc.send("START_SESSION", Map.of());
        pcAsLearner.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "QL", "type", "SINGLE", "mode", "POLL",
                "text", "Ready?", "options", opts("Yes", "No"))));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        assertEquals(pushId, pcAsLearner.next("QUESTION_PUSHED").at("/data/pushId").asText());
        pcAsLearner.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "choice", List.of("o1")));
        assertEquals("RECORDED", pcAsLearner.next("SUBMIT_ANSWER_RESULT").path("status").asText());
        assertEquals("pc", pc.next("ANSWER_RECEIVED").at("/data/userId").asText());

        // closing the learner tab is a learner leaving: the room stays LIVE for the PC
        pcAsLearner.close();
        pc.next("PARTICIPANT_LEFT");
        pc.send("STOP_ANSWERS", Map.of("pushId", pushId));
        assertTrue(pc.next("STOP_ANSWERS_RESULT").path("error").isMissingNode(), "still live");
    }

    /** A pass for the room's ids (the group id is the test's room name), as #14 validate writes it. */
    private Client connect(String code, String user, String role) {
        return connectRaw("/ws?pass=" + TestPasses.forIds(authStore, "do_P1", "B1", "S1", code, user, role, null));
    }

    static List<Map<String, String>> opts(String... texts) {
        List<Map<String, String>> l = new java.util.ArrayList<>();
        for (int i = 0; i < texts.length; i++) {
            l.add(Map.of("id", "o" + (i + 1), "text", texts[i]));
        }
        return l;
    }

    private Client connectRaw(String path) {
        return new Client("ws://localhost:" + port + path, mapper);
    }

}
