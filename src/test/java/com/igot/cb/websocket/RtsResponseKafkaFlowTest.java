package com.igot.cb.websocket;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.events.InMemoryCassandra;
import com.igot.cb.websocket.WsClient.Client;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * rts.response end to end on a real (embedded) Kafka broker: a live session over WebSockets → the WebSocket module's
 * events (KafkaEventSender, through the Redis outbox) → the REST module's consumer (group rts-api-persister) →
 * rts_response and rts_session_link (in memory here). Also: a failed Cassandra write, or an event that can never be
 * written, is logged and skipped, and the consumer goes on with the next event.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "rts.kafka.enabled=true", "rtsapi.response-consumer.enabled=true",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}", "rtsapi.response-consumer.concurrency=2"})
@EmbeddedKafka(partitions = 3, topics = {"rts.response"})
class RtsResponseKafkaFlowTest {

    @TestConfiguration
    static class Tables {
        @Bean
        @Primary
        InMemoryCassandra inMemoryCassandra() {
            return new InMemoryCassandra();
        }
    }

    @BeforeAll
    static void needsRedis() {
        Assumptions.assumeTrue(RedisAvailable.up(), "Redis not running on localhost:6379");
    }

    @LocalServerPort
    int port;

    @Autowired
    com.igot.cb.websocket.auth.AuthStore authStore;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    CassandraOperation cassandra;

    @Autowired
    KafkaTemplate<String, String> kafka;

    final String batch = "B-" + UUID.randomUUID().toString().substring(0, 6);

    InMemoryCassandra tables() {
        return (InMemoryCassandra) cassandra;
    }

    /** A timeuuid, as rts_question.question_id (version 1). */
    static String timeuuid(long seq) {
        long time = 0x1f0cb2e00000000L + seq;
        long msb = (time << 32) | ((time >>> 16) & 0xFFFF0000L) | 0x1000L | ((time >>> 48) & 0x0FFFL);
        return new UUID(msb, 0x8de90242ac120002L).toString();
    }

    @Test
    void aLiveSessionReachesCassandraThroughKafka() throws Exception {
        String q1 = timeuuid(1);
        String q2 = timeuuid(2);
        Client pc = connect("pc", "COORDINATOR");
        pc.next("SESSION_STATE");
        Client asha = connect("asha", "PARTICIPANT");
        asha.next("SESSION_STATE");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");

        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", q1, "type", "SINGLE", "mode", "GRADED",
                "text", "Pick", "options", List.of(Map.of("id", "o1", "text", "A"), Map.of("id", "o2", "text", "B")),
                "correctOptionIds", List.of("o2"))));
        String p1 = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p1, "choice", List.of("o2")));
        assertEquals("RECORDED", asha.next("SUBMIT_ANSWER_RESULT").path("status").asText());

        // the next question closes q1: its answers go to Kafka, the consumer writes them
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", q2, "type", "TEXT", "text", "Why?")));
        String p2 = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", p2, "text", "Clear examples"));
        asha.next("SUBMIT_ANSWER_RESULT");
        await(() -> row(q1, "asha") != null);
        Map<String, Object> r1 = row(q1, "asha");
        assertEquals("{\"choice\":[\"o2\"]}", r1.get(Constants.ANSWER));
        assertEquals(true, r1.get(Constants.IS_CORRECT));
        assertEquals("asha", r1.get(Constants.USER_NAME), "the name she joined with");
        assertEquals("NEXT", r1.get(Constants.CLOSED_REASON));
        assertEquals(1, r1.get(Constants.PUSH_SEQ));

        // End: q2 is closed first (SESSION_END), then the end of the session reaches the link row
        pc.send("END_SESSION", Map.of());
        pc.next("END_SESSION_RESULT");
        await(() -> link() != null && "ENDED".equals(link().get(Constants.LIVE_STATUS)));
        Map<String, Object> r2 = row(q2, "asha");
        assertEquals("{\"text\":\"Clear examples\"}", r2.get(Constants.ANSWER));
        assertEquals("SESSION_END", r2.get(Constants.CLOSED_REASON));
        assertEquals("ENDED_BY_COORDINATOR", link().get(Constants.END_REASON));
        assertEquals("pc", link().get(Constants.ENDED_BY));
        assertEquals(1, link().get(Constants.JOINED_COUNT));
        assertEquals(1, link().get(Constants.RESPONDER_COUNT), "counted after both questions' answers were written");
    }

    @Test
    void cassandraDownTheEventIsLoggedAndSkipped() throws Exception {
        String key = "do_P1|" + batch + "|S1|grp_R";
        String q = timeuuid(7);
        tables().failNext.set(1);
        kafka.send("rts.response", key, """
                {"eid":"RTS_QUESTION_RESPONSES","eventId":"e1","programId":"do_P1","batchId":"%s","sessionId":"S1",
                 "rtsQuestionGroupId":"grp_R","questionId":"%s","pushSeq":1,"closedReason":"STOPPED","closedOn":1795421530000,
                 "responses":[{"userId":"ravi","answer":{"choice":["o1"]},"isCorrect":false,"answeredOn":1795421512000}]}
                """.formatted(batch, q)).get();
        kafka.send("rts.response", key, """
                {"eid":"RTS_SESSION_ENDED","programId":"do_P1","batchId":"%s","sessionId":"S1","rtsQuestionGroupId":"grp_R",
                 "endReason":"COORDINATOR_LEFT","endedOn":1795422100000,"endedBy":null,"joinedCount":3}
                """.formatted(batch)).get();
        await(() -> tables().links.get(List.of("do_P1", "S1", batch, "grp_R")) != null);
        assertEquals(0, tables().failNext.get(), "the answers' write failed once");
        assertEquals(0, tables().links.get(List.of("do_P1", "S1", batch, "grp_R")).get(Constants.RESPONDER_COUNT),
                "not retried: the answers were skipped, the next event was still written");
        assertTrue(tables().responses.keySet().stream().noneMatch(k -> k.contains(UUID.fromString(q))));
    }

    @Test
    void anEventThatCanNeverBeWrittenIsSkipped() throws Exception {
        String key = "do_P1|" + batch + "|S1|grp_X";
        kafka.send("rts.response", key, "{\"eid\":\"RTS_QUESTION_RESPONSES\",\"programId\":\"do_P1\"}").get();
        kafka.send("rts.response", key, """
                {"eid":"RTS_SESSION_ENDED","programId":"do_P1","batchId":"%s","sessionId":"S1","rtsQuestionGroupId":"grp_X",
                 "endReason":"ENDED_BY_COORDINATOR","endedOn":1795422100000,"endedBy":"pc","joinedCount":0}
                """.formatted(batch)).get();
        await(() -> tables().links.get(List.of("do_P1", "S1", batch, "grp_X")) != null);
        assertEquals("ENDED", tables().links.get(List.of("do_P1", "S1", batch, "grp_X")).get(Constants.LIVE_STATUS),
                "the consumer went on after the bad event");
    }

    // ---------------------------------------------------------------- helpers

    private Map<String, Object> row(String questionId, String user) {
        return tables().responses.get(List.of("do_P1", batch, "S1", "grp_A", UUID.fromString(questionId), user));
    }

    private Map<String, Object> link() {
        return tables().links.get(List.of("do_P1", "S1", batch, "grp_A"));
    }

    private Client connect(String user, String role) {
        return new Client("ws://localhost:" + port + "/ws?pass="
                + TestPasses.forIds(authStore, "do_P1", batch, "S1", "grp_A", user, role, null), mapper);
    }

    private static void await(BooleanSupplier done) throws InterruptedException {
        long until = System.currentTimeMillis() + 30_000;
        while (!done.getAsBoolean()) {
            if (System.currentTimeMillis() > until) {
                throw new AssertionError("Not written within 30 s");
            }
            Thread.sleep(100);
        }
    }
}
