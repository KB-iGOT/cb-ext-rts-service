package com.igot.cb.websocket.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.RtsSettings;
import com.igot.cb.websocket.events.RoomEvents;
import com.igot.cb.websocket.events.RunEndRecorder;
import com.igot.cb.websocket.presence.PodPresence;
import com.igot.cb.websocket.stats.Stats;
import com.igot.cb.websocket.store.RoomKeys;
import com.igot.cb.websocket.store.SessionBus;
import com.igot.cb.websocket.store.SessionBus.Event;
import com.igot.cb.websocket.store.SessionStore;
import com.igot.cb.websocket.store.SessionView;
import com.igot.cb.websocket.store.SessionView.Delivery;
import com.igot.cb.websocket.store.SessionView.Left;
import com.igot.cb.websocket.store.SessionView.Option;
import com.igot.cb.websocket.store.SessionView.PushResult;
import com.igot.cb.websocket.store.SessionView.PushView;
import com.igot.cb.websocket.store.SessionView.Question;
import com.igot.cb.websocket.store.SessionView.Status;
import com.igot.cb.websocket.store.SessionView.TextAnswer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.web.reactive.socket.WebSocketSession;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * SessionManager without Redis: the store, bus, presence and room events are mocks, so these run everywhere (the
 * Redis flow tests skip when no Redis is up). Covers what the PC and learners get: SESSION_STATE (with the "Who
 * responded" list), the PC's question controls, answers (ANSWER_RECEIVED) and LIVE_STATS.
 */
class SessionManagerUnitTest {

    static final String CODE = "room1";
    static final RoomKeys.Ids IDS = new RoomKeys.Ids("do_P1", "B1", "S1", "do_G1");
    static final ObjectMapper MAPPER = new ObjectMapper();

    SessionStore store = mock(SessionStore.class);
    SessionBus bus = mock(SessionBus.class);
    PodPresence presence = mock(PodPresence.class);
    RoomEvents events = mock(RoomEvents.class);
    RunEndRecorder runEnds = mock(RunEndRecorder.class);
    List<Event> published = new CopyOnWriteArrayList<>();
    SessionManager manager;

    static Question multi() {
        return new Question("Q1", "MULTI", "GRADED", "Pick", List.of(new Option("o1", "One", null),
                new Option("o2", "Two", null), new Option("o3", "Three", null)), List.of("o1", "o2"), null);
    }

    static SessionView live(PushView p) {
        return new SessionView(CODE, CODE, Status.LIVE, "pc", 0, 1, p, IDS);
    }

    @BeforeEach
    void setUp() {
        when(presence.heartbeat()).thenReturn(Mono.just(false));
        when(presence.claimDeadPods(anyLong())).thenReturn(Flux.empty());
        when(presence.takePausedBefore(anyLong())).thenReturn(Flux.empty());
        when(presence.add(any())).thenReturn(Mono.empty());
        when(presence.remove(any())).thenReturn(Mono.just(true));
        when(events.retry()).thenReturn(Mono.empty());
        when(events.questionClosed(anyString(), anyString(), anyString(), anyLong())).thenReturn(Mono.empty());
        when(bus.publish(any())).thenAnswer(i -> {
            published.add(i.getArgument(0));
            return Mono.empty();
        });
        when(bus.subscribe(anyString())).thenReturn(Mono.empty());
        when(store.rememberIds(anyString(), any())).thenReturn(Mono.empty());
        when(store.pcJoin(anyString(), anyString())).thenReturn(Mono.just(1L));
        when(store.join(anyString(), anyString(), anyString(), anyInt())).thenReturn(Mono.just(1L));
        when(store.connected(CODE)).thenReturn(Mono.just(3L));
        when(store.participants(CODE)).thenReturn(Mono.just(List.of()));
        when(store.askedQuestions(CODE)).thenReturn(Mono.just(List.of()));
        when(store.textAnswers(anyString(), anyString())).thenReturn(Mono.just(List.of()));
        when(store.results(anyString(), any())).thenReturn(Mono.just(Map.of("total", 2)));
        when(store.hasAnswered(anyString(), anyString(), anyString())).thenReturn(Mono.just(false));
        when(store.answered(anyString(), anyString())).thenReturn(Mono.just(2L));
        when(store.delivery(anyString(), anyString())).thenReturn(Mono.just(new Delivery(3, List.of("u9"))));
        manager = manager(false);
    }

    /** The bus listener the manager registered (events of surveys with sockets on this pod). */
    @SuppressWarnings("unchecked")
    java.util.function.Consumer<Event> busListener() {
        org.mockito.ArgumentCaptor<java.util.function.Consumer<Event>> listener =
                org.mockito.ArgumentCaptor.forClass(java.util.function.Consumer.class);
        org.mockito.Mockito.verify(bus, org.mockito.Mockito.atLeastOnce()).onEvent(listener.capture());
        return listener.getValue();
    }

    /** startOnPcJoin: the room starts when the PC joins (else it waits for START_SESSION). */
    SessionManager manager(boolean startOnPcJoin) {
        RtsSettings settings = new RtsSettings(
                new RtsSettings.Ws("/ws", 65536, Duration.ofHours(1), Duration.ofHours(2), 64, false),
                new RtsSettings.Room(500, Duration.ofMinutes(5), Duration.ofMillis(50), Duration.ZERO, 180,
                        startOnPcJoin, Duration.ofHours(12), Duration.ofHours(1), Duration.ofSeconds(2)),
                new RtsSettings.Stats(Duration.ofMinutes(1), false),
                new RtsSettings.Pod(Duration.ofHours(1), Duration.ofHours(2)), null, null);
        Stats stats = new Stats(new SimpleMeterRegistry(), settings, "pod-a");
        return new SessionManager(store, events, bus, presence, new Frames(MAPPER), MAPPER, stats, settings,
                runEnds, "pod-a");
    }

    @AfterEach
    void tearDown() {
        manager.stop();
    }

    /** A socket whose frames are collected as JSON. */
    static final class Socket {
        final Conn conn;
        final List<JsonNode> frames = new CopyOnWriteArrayList<>();
        final BlockingQueue<JsonNode> arriving = new LinkedBlockingQueue<>();

        Socket(String userId, boolean coordinator, boolean stage, RoomKeys.Ids ids) {
            WebSocketSession ws = mock(WebSocketSession.class);
            when(ws.bufferFactory()).thenReturn(DefaultDataBufferFactory.sharedInstance);
            when(ws.isOpen()).thenReturn(true);
            when(ws.close(any())).thenReturn(Mono.empty());
            conn = new Conn(ws, CODE, ids, userId, "Name " + userId, coordinator, stage, 64,
                    new Stats(new SimpleMeterRegistry(), new RtsSettings(null, null,
                            new RtsSettings.Stats(Duration.ofMinutes(1), false), null, null, null), "pod-a"));
            conn.outbound().subscribe(m -> {
                try {
                    JsonNode f = MAPPER.readTree(m.getPayloadAsText());
                    frames.add(f);
                    arriving.add(f);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
        }

        /** The next frame of this event, waiting up to 3 s for it (frames sent later, by a timer). */
        JsonNode next(String name) throws InterruptedException {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            for (long left = until - System.nanoTime(); left > 0; left = until - System.nanoTime()) {
                JsonNode f = arriving.poll(left, TimeUnit.NANOSECONDS);
                if (f != null && name.equals(f.path("event").asText())) {
                    return f;
                }
            }
            throw new AssertionError("no " + name + " in " + frames);
        }

        JsonNode event(String name) {
            return frames.stream().filter(f -> name.equals(f.path("event").asText())).reduce((a, b) -> b)
                    .orElseThrow(() -> new AssertionError("no " + name + " in " + frames));
        }
    }

    static Socket pc() {
        return new Socket("pc", true, false, IDS);
    }

    static Socket learner(String userId) {
        return new Socket(userId, false, false, IDS);
    }

    String publishedTarget(String event) {
        return published.stream().filter(x -> event.equals(x.event())).reduce((a, b) -> b)
                .orElseThrow(() -> new AssertionError("no " + event + " published")).target();
    }

    JsonNode publishedData(String event) throws Exception {
        Event e = published.stream().filter(x -> event.equals(x.event())).reduce((a, b) -> b)
                .orElseThrow(() -> new AssertionError("no " + event + " published"));
        return MAPPER.readTree(e.frame()).path("data");
    }

    void send(Socket s, String event, Map<String, Object> data) throws Exception {
        manager.onFrame(s.conn, MAPPER.writeValueAsString(Map.of("event", event, "requestId", "r1", "data", data)))
                .block(Duration.ofSeconds(5));
    }

    // ---------------------------------------------------------------- SESSION_STATE

    @Test
    void pcGetsWhoAnsweredAsCorrectAndIncorrect() {
        PushView p = new PushView("P-1", multi(), true, null, false, false);
        when(store.view(CODE)).thenReturn(Mono.just(live(p)));
        when(store.responses(CODE, "Q1")).thenReturn(Mono.just(Map.of(
                "u1", "{\"name\":\"Asha\",\"answer\":{\"choice\":[\"o2\",\"o1\"]},\"isCorrect\":true,\"answeredOn\":10}",
                "u2", "{\"name\":\"Ravi\",\"answer\":{\"choice\":[\"o2\"]},\"isCorrect\":false,\"answeredOn\":20}")));
        Socket pc = pc();
        manager.onJoined(pc.conn).block(Duration.ofSeconds(5));

        JsonNode d = pc.event("SESSION_STATE").path("data");
        assertEquals("COORDINATOR", d.path("role").asText());
        assertEquals("do_P1", d.path("programId").asText());
        assertEquals("do_G1", d.path("rtsQuestionGroupId").asText());
        assertEquals("[\"A\",\"B\"]", d.at("/currentPush/correctLabels").toString());
        JsonNode groups = d.at("/currentPush/responderGroups");
        assertEquals("CORRECT 1 Asha [\"B\",\"A\"]", groups.at("/0/outcome").asText() + " "
                + groups.at("/0/count").asInt() + " " + groups.at("/0/respondents/0/name").asText() + " "
                + groups.at("/0/respondents/0/choiceLabels"));
        assertEquals("INCORRECT 1 Ravi", groups.at("/1/outcome").asText() + " " + groups.at("/1/count").asInt() + " "
                + groups.at("/1/respondents/0/name").asText());
        assertTrue(d.at("/currentPush/responders").isMissingNode());
    }

    @Test
    void pcOfAWordCloudGetsOneListAndStageViewNone() {
        Question words = new Question("QW", "WORD_CLOUD", "POLL", "One word", null, null, 20);
        when(store.view(CODE)).thenReturn(Mono.just(live(new PushView("P-2", words, true, null, false, false))));
        when(store.responses(CODE, "QW")).thenReturn(Mono.just(Map.of(
                "u1", "{\"name\":\"Asha\",\"answer\":{\"words\":[\"seva\"]},\"answeredOn\":10}")));
        Socket pc = pc();
        manager.onJoined(pc.conn).block(Duration.ofSeconds(5));
        JsonNode cp = pc.event("SESSION_STATE").at("/data/currentPush");
        assertEquals("seva", cp.at("/responders/0/words/0").asText());
        assertTrue(cp.path("responderGroups").isMissingNode());

        Socket stage = new Socket("pc", true, true, null);
        manager.onJoined(stage.conn).block(Duration.ofSeconds(5));
        JsonNode s = stage.event("SESSION_STATE").path("data");
        assertTrue(s.at("/currentPush/responders").isMissingNode());
        assertEquals("STAGE", s.path("view").asText());
        assertEquals("do_P1", s.path("programId").asText(), "the room's ids when the socket has none");
    }

    @Test
    void learnerGetsShownResultsAndTheRevealedAnswerButNoList() throws Exception {
        PushView p = new PushView("P-1", multi(), false, null, true, true);
        when(store.view(CODE)).thenReturn(Mono.just(live(p)));
        when(store.hasAnswered(CODE, "Q1", "u1")).thenReturn(Mono.just(true));
        Socket asha = learner("u1");
        manager.onJoined(asha.conn).block(Duration.ofSeconds(5));
        JsonNode d = asha.event("SESSION_STATE").path("data");
        JsonNode cp = d.path("currentPush");
        assertTrue(cp.path("resultsShown").asBoolean());
        assertEquals(2, cp.at("/results/total").asInt());
        assertEquals("o1", cp.at("/correctOptionIds/0").asText());
        assertTrue(cp.path("responderGroups").isMissingNode());
        assertEquals("RECORDED", d.at("/myAnswer/status").asText());
        assertEquals("u1", publishedData("PARTICIPANT_JOINED").path("userId").asText());
    }

    @Test
    void noIdsAndNoQuestion() {
        when(store.view(CODE)).thenReturn(Mono.just(new SessionView(CODE, CODE, Status.WAITING, null, 0, 0, null,
                null)));
        Socket pc = new Socket("pc", true, false, null);
        manager.onJoined(pc.conn).block(Duration.ofSeconds(5));
        JsonNode d = pc.event("SESSION_STATE").path("data");
        assertTrue(d.path("programId").isMissingNode());
        assertTrue(d.path("currentPush").isMissingNode());
    }

    // ---------------------------------------------------------------- PC controls

    @Test
    void pushClosesThePreviousQuestionAndReportsDelivery() throws Exception {
        Question q = multi();
        PushView p = new PushView("P-2", q, true, null, false, false);
        when(store.push(eq(CODE), any(), any(), anyLong())).thenReturn(Mono.just(new PushResult(CODE, p, "P-1", "Q0",
                2)));
        when(store.close(CODE, null, "Q0")).thenReturn(Mono.just(true));
        Socket pc = pc();
        send(pc, "PUSH_QUESTION", Map.of("question", Map.of("questionId", "Q1", "type", "MULTI", "text", "Pick",
                "options", List.of(Map.of("id", "o1", "text", "One"), Map.of("id", "o2", "text", "Two")),
                "correctOptionIds", List.of("o1")), "timerSec", 30));
        JsonNode ok = pc.event("PUSH_QUESTION_RESULT").path("data");
        assertEquals("P-2", ok.path("pushId").asText());
        assertEquals("Q1", ok.path("questionId").asText());
        assertEquals("P-1", publishedData("ANSWERS_STOPPED").path("pushId").asText());
        JsonNode delivery = pc.next("PUSH_DELIVERY").path("data");
        assertEquals("u9", delivery.at("/failed/0/userId").asText());
    }

    /** KB-16819: a co-trainer's Deck follows the question the PC pushed; Stage View gets it without the answer. */
    @Test
    void aPushedQuestionReachesEveryCoordinatorsDeckAndStageViewWithoutTheAnswer() throws Exception {
        PushView p = new PushView("P-2", multi(), true, null, false, false);
        when(store.push(eq(CODE), any(), any(), anyLong())).thenReturn(Mono.just(new PushResult(CODE, p, null, null,
                1)));
        when(store.addDelivery(anyString(), anyString(), anyLong(), any())).thenReturn(Mono.empty());
        Socket pc = pc();
        Socket coTrainer = new Socket("ct", true, false, IDS);
        Socket stage = new Socket("tr", true, true, IDS);
        Socket asha = learner("u1");
        for (Socket s : List.of(pc, coTrainer, stage, asha)) {
            assertTrue(manager.join(s.conn).block(Duration.ofSeconds(5)));
        }
        send(pc, "PUSH_QUESTION", Map.of("question", Map.of("questionId", "Q1", "type", "MULTI", "text", "Pick",
                "options", List.of(Map.of("id", "o1", "text", "One"), Map.of("id", "o2", "text", "Two")),
                "correctOptionIds", List.of("o1"))));
        List<Event> pushed = published.stream().filter(e -> "QUESTION_PUSHED".equals(e.event())).toList();
        assertEquals(List.of("PARTICIPANTS", "COORDINATORS"), pushed.stream().map(Event::target).toList());
        assertEquals("P-2", pushed.get(0).pushId(), "the learners' copy counts deliveries");
        assertNull(pushed.get(1).pushId(), "the coordinators' copy does not");
        pushed.forEach(busListener());

        JsonNode deck = coTrainer.event("QUESTION_PUSHED").path("data");
        assertEquals("P-2", deck.path("pushId").asText());
        assertEquals("o1", deck.at("/correctOptionIds/0").asText(), "the Deck has the answer");
        assertEquals("P-2", pc.event("QUESTION_PUSHED").at("/data/pushId").asText(), "same pushId as its reply");
        for (Socket watcher : List.of(stage, asha)) {
            List<JsonNode> got = watcher.frames.stream()
                    .filter(f -> "QUESTION_PUSHED".equals(f.path("event").asText())).toList();
            assertEquals(1, got.size(), "one copy: the learners'");
            assertEquals("P-2", got.get(0).at("/data/pushId").asText());
            assertTrue(got.get(0).path("data").path("correctOptionIds").isMissingNode(), "never the answer");
        }
        // delivered to the one learner: Stage View and the Decks are not counted
        org.mockito.Mockito.verify(store).addDelivery(CODE, "P-2", 1, List.of());
    }

    @Test
    void stageViewGetsWhatCoordinatorsGetExceptWhoAnsweredAndTheirCopyOfAQuestion() {
        java.util.function.BiFunction<String, String, Event> ev = (name, target) ->
                new Event(CODE, name, target, null, false, new byte[0]);
        assertTrue(SessionManager.forStageView(ev.apply("RESULTS_SHOWN", "ALL")));
        assertTrue(SessionManager.forStageView(ev.apply("PARTICIPANT_JOINED", "COORDINATORS")));
        assertFalse(SessionManager.forStageView(ev.apply("COORDINATOR_AWAY", "PARTICIPANTS")));
        assertFalse(SessionManager.forStageView(ev.apply("ANSWER_RECEIVED", "COORDINATORS")));
        assertTrue(SessionManager.forStageView(ev.apply("QUESTION_PUSHED", "PARTICIPANTS")));
        assertFalse(SessionManager.forStageView(ev.apply("QUESTION_PUSHED", "COORDINATORS")));
    }

    @Test
    void pushOfABadQuestionIsRefused() throws Exception {
        Socket pc = pc();
        send(pc, "PUSH_QUESTION", Map.of("question", Map.of("type", "SINGLE", "text", "Pick")));
        assertEquals("BAD_MESSAGE", pc.event("PUSH_QUESTION_RESULT").at("/error/code").asText());
    }

    @Test
    void stopResumeShowAndReveal() throws Exception {
        PushView p = new PushView("P-1", multi(), true, null, false, false);
        when(store.view(CODE)).thenReturn(Mono.just(live(p)));
        when(store.close(CODE, "P-1", "Q1")).thenReturn(Mono.just(true));
        when(store.reopen(eq(CODE), eq("P-1"), eq("Q1"), any())).thenReturn(Mono.just(p));
        when(store.mark(eq(CODE), eq("P-1"), eq("Q1"), anyString())).thenReturn(Mono.just(true));
        Socket pc = pc();

        send(pc, "STOP_ANSWERS", Map.of("pushId", "P-1", "reason", "TIMER"));
        assertEquals(2, pc.event("STOP_ANSWERS_RESULT").at("/data/answered").asInt());
        assertEquals("TIMER", publishedData("ANSWERS_STOPPED").path("reason").asText());

        send(pc, "RESUME_ANSWERS", Map.of("pushId", "P-1", "timerSec", 20));
        assertEquals("P-1", pc.event("RESUME_ANSWERS_RESULT").at("/data/pushId").asText());
        assertEquals("P-1", publishedData("ANSWERS_RESUMED").path("pushId").asText());

        send(pc, "SHOW_RESULTS", Map.of("pushId", "P-1"));
        assertEquals("P-1", pc.event("SHOW_RESULTS_RESULT").at("/data/pushId").asText());
        assertEquals(2, publishedData("RESULTS_SHOWN").path("total").asInt());

        send(pc, "REVEAL_ANSWER", Map.of("pushId", "P-1"));
        assertEquals("P-1", pc.event("REVEAL_ANSWER_RESULT").at("/data/pushId").asText());
        assertEquals("o2", publishedData("ANSWER_REVEALED").at("/correctOptionIds/1").asText());

        send(pc, "STOP_ANSWERS", Map.of("pushId", "P-9"));
        assertEquals("NOT_CURRENT_QUESTION", pc.event("STOP_ANSWERS_RESULT").at("/error/code").asText());
    }

    /** KB-16828: the PC switches "Show live results on learners' device" off, and on again. */
    @Test
    void hideResultsTakesTheResultsOffTheLearnersScreens() throws Exception {
        PushView p = new PushView("P-1", multi(), false, null, true, false);
        when(store.view(CODE)).thenReturn(Mono.just(live(p)));
        when(store.mark(CODE, "P-1", "Q1", "shown", false)).thenReturn(Mono.just(true));
        Socket pc = pc();

        send(pc, "HIDE_RESULTS", Map.of("pushId", "P-1"));
        assertEquals("P-1", pc.event("HIDE_RESULTS_RESULT").at("/data/pushId").asText());
        assertEquals("P-1", publishedData("RESULTS_HIDDEN").path("pushId").asText());
        assertEquals("ALL", publishedTarget("RESULTS_HIDDEN"));
        org.mockito.Mockito.verify(store).mark(CODE, "P-1", "Q1", "shown", false);

        // not the current question, or another one pushed meanwhile: refused, nothing sent
        published.clear();
        send(pc, "HIDE_RESULTS", Map.of("pushId", "P-9"));
        assertEquals("NOT_CURRENT_QUESTION", pc.event("HIDE_RESULTS_RESULT").at("/error/code").asText());
        when(store.mark(CODE, "P-1", "Q1", "shown", false)).thenReturn(Mono.just(false));
        send(pc, "HIDE_RESULTS", Map.of("pushId", "P-1"));
        assertEquals("NOT_CURRENT_QUESTION", pc.event("HIDE_RESULTS_RESULT").at("/error/code").asText());
        assertTrue(published.isEmpty());

        // learners and Stage View can't
        for (Socket s : List.of(learner("u1"), new Socket("tr", true, true, IDS))) {
            send(s, "HIDE_RESULTS", Map.of("pushId", "P-1"));
            assertTrue(s.event("HIDE_RESULTS_RESULT").path("error").isObject(), "refused");
        }
        assertTrue(published.isEmpty());
    }

    // ---------------------------------------------------------------- answers

    @Test
    void aChoiceAnswerTellsThePcWhoAnsweredWhat() throws Exception {
        PushView p = new PushView("P-1", multi(), true, null, false, false);
        when(store.view(CODE)).thenReturn(Mono.just(live(p)));
        when(store.submit(anyString(), anyString(), anyString(), anyString(), anyString(), anyList(), anyList(),
                isNull(), anyString(), anyLong(), anyLong())).thenReturn(Mono.just("RECORDED"));
        Socket asha = learner("u1");
        send(asha, "SUBMIT_ANSWER", Map.of("pushId", "P-1", "choice", List.of("o2", "o1")));
        assertEquals("RECORDED", asha.event("SUBMIT_ANSWER_RESULT").path("status").asText());
        JsonNode d = publishedData("ANSWER_RECEIVED");
        assertEquals("u1", d.path("userId").asText());
        assertEquals("Q1", d.path("questionId").asText());
        assertEquals("o2", d.at("/choice/0").asText());
        assertTrue(d.path("isCorrect").asBoolean());
        assertTrue(d.path("words").isMissingNode());
    }

    @Test
    void wordAndTextAnswers() throws Exception {
        Question words = new Question("QW", "WORD_CLOUD", "POLL", "One word", null, null, 20);
        when(store.view(CODE)).thenReturn(Mono.just(live(new PushView("P-2", words, true, null, false, false))));
        when(store.submit(anyString(), anyString(), anyString(), anyString(), anyString(), anyList(), anyList(),
                any(), anyString(), anyLong(), anyLong())).thenReturn(Mono.just("RECORDED"));
        Socket asha = learner("u1");
        send(asha, "SUBMIT_ANSWER", Map.of("pushId", "P-2", "words", List.of(" Seva ")));
        JsonNode d = publishedData("ANSWER_RECEIVED");
        assertEquals("Seva", d.at("/words/0").asText(), "as typed, spaces tidied");
        assertTrue(d.path("choice").isMissingNode());

        Question text = new Question("QT", "TEXT", "POLL", "Why?", null, null, 100);
        when(store.view(CODE)).thenReturn(Mono.just(live(new PushView("P-3", text, true, null, false, false))));
        Socket ravi = learner("u2");
        send(ravi, "SUBMIT_ANSWER", Map.of("pushId", "P-3", "text", "Because"));
        assertEquals("Because", publishedData("LIVE_TEXT_ANSWERS").at("/items/0/text").asText());
        assertEquals("P-3", publishedData("LIVE_TEXT_ANSWERS").path("pushId").asText());
    }

    @Test
    void answersThatAreNotRecorded() throws Exception {
        PushView p = new PushView("P-1", multi(), true, null, false, false);
        when(store.view(CODE)).thenReturn(Mono.just(live(p)));
        when(store.submit(anyString(), anyString(), anyString(), anyString(), anyString(), anyList(), anyList(),
                isNull(), anyString(), anyLong(), anyLong())).thenReturn(Mono.just("ALREADY_ANSWERED"));
        Socket asha = learner("u1");
        send(asha, "SUBMIT_ANSWER", Map.of("pushId", "P-1", "choice", List.of("o1")));
        assertEquals("ALREADY_ANSWERED", asha.event("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        send(asha, "SUBMIT_ANSWER", Map.of("pushId", "P-1", "choice", List.of("o9")));
        assertEquals("INVALID_ANSWER", asha.event("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        send(asha, "SUBMIT_ANSWER", Map.of("choice", List.of("o1")));
        assertEquals("INVALID_ANSWER", asha.event("SUBMIT_ANSWER_RESULT").at("/error/code").asText());
        assertTrue(published.stream().noneMatch(e -> "ANSWER_RECEIVED".equals(e.event())));
    }

    // ---------------------------------------------------------------- live stats and leaving

    @Test
    void pcOnThisPodGetsLiveStatsAndLearnersLeaving() throws Exception {
        PushView p = new PushView("P-1", multi(), true, null, false, false);
        when(store.view(CODE)).thenReturn(Mono.just(live(p)));
        Socket pc = pc();
        assertTrue(manager.join(pc.conn).block(Duration.ofSeconds(5)));
        JsonNode stats = pc.next("LIVE_STATS").path("data");
        assertEquals("P-1", stats.path("pushId").asText());
        assertEquals(2, stats.path("answered").asInt());

        Socket asha = learner("u1");
        assertTrue(manager.join(asha.conn).block(Duration.ofSeconds(5)));
        when(store.leave(CODE, "u1")).thenReturn(Mono.just(new Left(2, false)));
        manager.onLeft(asha.conn, "CONNECTION_LOST").block(Duration.ofSeconds(5));
        JsonNode left = publishedData("PARTICIPANT_LEFT");
        assertEquals("u1", left.path("userId").asText());
        assertFalse(left.path("reason").asText().isEmpty());
    }

    @Test
    void textAnswersOfAnOpenEndedQuestionGoToThePc() {
        Question text = new Question("QT", "TEXT", "POLL", "Why?", null, null, 100);
        when(store.view(CODE)).thenReturn(Mono.just(live(new PushView("P-3", text, true, null, false, false))));
        when(store.textAnswers(CODE, "P-3")).thenReturn(Mono.just(List.of(new TextAnswer("u1", "Asha", "Hi"))));
        when(store.responses(CODE, "QT")).thenReturn(Mono.just(Map.of()));
        Socket pc = pc();
        manager.onJoined(pc.conn).block(Duration.ofSeconds(5));
        JsonNode cp = pc.event("SESSION_STATE").at("/data/currentPush");
        assertEquals("Hi", cp.at("/textAnswers/0/text").asText());
        assertEquals(0, cp.path("responders").size());
    }

    @Test
    void revealOfAnOpenEndedQuestionGivesEveryoneTheAnswersWithoutNames() throws Exception {
        Question text = new Question("QT", "TEXT", "POLL", "Why?", null, null, 100);
        PushView p = new PushView("P-3", text, true, null, false, false);
        when(store.view(CODE)).thenReturn(Mono.just(live(p)));
        when(store.mark(eq(CODE), eq("P-3"), eq("QT"), anyString())).thenReturn(Mono.just(true));
        when(store.textAnswers(CODE, "P-3")).thenReturn(Mono.just(List.of(new TextAnswer("u1", "Asha", "Listen first"),
                new TextAnswer("u2", "Ravi", "Serve"))));
        Socket pc = pc();
        send(pc, "SHOW_RESULTS", Map.of("pushId", "P-3"));
        assertTrue(publishedData("RESULTS_SHOWN").path("answers").isMissingNode(), "Show results: the count only");

        send(pc, "REVEAL_ANSWER", Map.of("pushId", "P-3"));
        assertEquals("P-3", pc.event("REVEAL_ANSWER_RESULT").at("/data/pushId").asText());
        JsonNode revealed = publishedData("ANSWER_REVEALED");
        assertEquals("[{\"text\":\"Listen first\"},{\"text\":\"Serve\"}]", revealed.path("answers").toString(),
                "oldest first, the text only");
        assertTrue(revealed.path("correctOptionIds").isMissingNode());

        // results shown before the reveal: the reveal sends them again, now with the answers
        when(store.view(CODE)).thenReturn(Mono.just(live(new PushView("P-3", text, true, null, true, false))));
        send(pc, "REVEAL_ANSWER", Map.of("pushId", "P-3"));
        assertEquals("Serve", publishedData("RESULTS_SHOWN").at("/answers/1/text").asText());
        assertEquals(2, publishedData("RESULTS_SHOWN").path("total").asInt());

        // revealed before the results are shown: the results carry the answers
        published.clear();
        when(store.view(CODE)).thenReturn(Mono.just(live(new PushView("P-3", text, true, null, false, true))));
        send(pc, "SHOW_RESULTS", Map.of("pushId", "P-3"));
        assertEquals("Listen first", publishedData("RESULTS_SHOWN").at("/answers/0/text").asText());

        when(store.view(CODE)).thenReturn(Mono.just(live(new PushView("P-3", text, true, null, true, true))));
        Socket asha = learner("u1");
        manager.onJoined(asha.conn).block(Duration.ofSeconds(5));
        JsonNode cp = asha.event("SESSION_STATE").at("/data/currentPush");
        assertEquals("Serve", cp.at("/answers/1/text").asText(), "after a refresh too");
        assertEquals("Serve", cp.at("/results/answers/1/text").asText());
        assertTrue(cp.at("/answers/0/name").isMissingNode());

        Question poll = new Question("QP", "SINGLE", "POLL", "Pick", multi().options(), null, null);
        when(store.view(CODE)).thenReturn(Mono.just(live(new PushView("P-4", poll, true, null, false, false))));
        send(pc, "REVEAL_ANSWER", Map.of("pushId", "P-4"));
        assertEquals("NOT_GRADED", pc.event("REVEAL_ANSWER_RESULT").at("/error/code").asText(), "a poll has none");
    }

    @Test
    void pushedQuestionsTake2To20OptionsAndOpenEndedUpTo300Characters() {
        java.util.function.IntFunction<JsonNode> choice = n -> {
            List<Map<String, String>> opts = new java.util.ArrayList<>();
            for (int i = 1; i <= n; i++) {
                opts.add(Map.of("id", "o" + i, "text", "Option " + i));
            }
            return MAPPER.valueToTree(Map.of("type", "MULTI", "mode", "POLL", "text", "Pick", "options", opts));
        };
        assertNull(SessionManager.validateQuestion(choice.apply(20)));
        assertEquals("Choice questions need 2-20 options", SessionManager.validateQuestion(choice.apply(21)));
        assertEquals("Choice questions need 2-20 options", SessionManager.validateQuestion(choice.apply(1)));
        assertNull(SessionManager.validateQuestion(MAPPER.valueToTree(Map.of("type", "TEXT", "text", "Why?",
                "maxChars", 300))));
        assertEquals("maxChars must be 1-300", SessionManager.validateQuestion(MAPPER.valueToTree(
                Map.of("type", "TEXT", "text", "Why?", "maxChars", 301))));

        Question text = new Question("QT", "TEXT", "POLL", "Why?", null, null, null);
        assertTrue(SessionManager.validAnswer(text, MAPPER.valueToTree(Map.of("text", "x".repeat(300))),
                new java.util.ArrayList<>(), new java.util.ArrayList<>()), "no maxChars: up to 300");
        assertFalse(SessionManager.validAnswer(text, MAPPER.valueToTree(Map.of("text", "x".repeat(301))),
                new java.util.ArrayList<>(), new java.util.ArrayList<>()));
    }

    // ---------------------------------------------------------------- start, end, PC back

    @Test
    void startAndEndBySessionCommands() throws Exception {
        SessionView started = new SessionView(CODE, CODE, Status.LIVE, "pc", 0, 0, null, IDS);
        when(store.start(CODE, "pc")).thenReturn(Mono.just(new SessionView.StartResult(started, true)));
        Socket pc = pc();
        send(pc, "START_SESSION", Map.of());
        assertEquals("LIVE", pc.event("START_SESSION_RESULT").at("/data/status").asText());
        assertEquals(CODE, publishedData("SESSION_STARTED").path("roomId").asText());
        assertEquals("ALL", publishedTarget("SESSION_STARTED"), "a co-trainer's Deck leaves the lobby too");

        when(store.view(CODE)).thenReturn(Mono.just(started));
        when(store.end(CODE)).thenReturn(Mono.just(started));
        when(store.joinedCount(CODE)).thenReturn(Mono.just(3L));
        when(events.sessionEnded(anyString(), any(), anyString(), any(), anyLong())).thenReturn(Mono.empty());
        when(runEnds.ended(any(), anyString(), any(), anyLong(), anyLong())).thenReturn(Mono.empty());
        send(pc, "END_SESSION", Map.of());
        JsonNode ended = pc.event("END_SESSION_RESULT").path("data");
        assertEquals(CODE, ended.path("roomId").asText());
        assertEquals(3, ended.path("participants").asInt());
        assertTrue(published.stream().anyMatch(e -> "SESSION_ENDED".equals(e.event())));
    }

    @Test
    void pcBackResumesAPausedRoom() throws Exception {
        SessionView paused = new SessionView(CODE, CODE, Status.PAUSED, "pc", 5, 0, null, IDS);
        when(store.view(CODE)).thenReturn(Mono.just(paused));
        when(store.resume(CODE)).thenReturn(Mono.just(live(null)));
        Socket pc = pc();
        manager.onJoined(pc.conn).block(Duration.ofSeconds(5));
        assertEquals("LIVE", pc.event("SESSION_STATE").at("/data/status").asText());
        assertTrue(published.stream().anyMatch(e -> "COORDINATOR_BACK".equals(e.event())));
    }

    @Test
    void pcJoiningStartsTheRoomWhenSoConfigured() throws Exception {
        manager.stop();
        manager = manager(true);
        when(store.view(CODE)).thenReturn(Mono.just(new SessionView(CODE, CODE, Status.WAITING, null, 0, 0, null,
                IDS)));
        when(store.start(CODE, "pc")).thenReturn(Mono.just(new SessionView.StartResult(live(null), true)));
        Socket pc = pc();
        manager.onJoined(pc.conn).block(Duration.ofSeconds(5));
        assertEquals(CODE, publishedData("SESSION_STARTED").path("roomId").asText());
        assertEquals("ALL", publishedTarget("SESSION_STARTED"));
    }

    @Test
    void surveyEventsReachThisPodsSockets() throws Exception {
        Socket asha = learner("u1");
        assertTrue(manager.join(asha.conn).block(Duration.ofSeconds(5)));
        java.util.function.Consumer<Event> listener = busListener();
        for (String event : List.of("SESSION_STARTED", "COORDINATOR_BACK")) {
            listener.accept(new Event(CODE, event, "PARTICIPANTS", null, false,
                    new Frames(MAPPER).event(event, CODE, Map.of("roomId", CODE))));
            assertEquals(CODE, asha.next(event).at("/data/roomId").asText());
        }
        assertEquals(1, manager.summary().get("live"));
    }
}
