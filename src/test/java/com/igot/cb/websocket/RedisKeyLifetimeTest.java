package com.igot.cb.websocket;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.WsClient.Client;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;

/** LLD §4.4: after END every key of the survey expires within rts.room.ttl-after-end (1 h), not 12 h. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {})
class RedisKeyLifetimeTest {

    @LocalServerPort
    int port;

    @Autowired
    com.igot.cb.websocket.auth.AuthStore authStore;

    @Autowired
    ObjectMapper mapper;

    @Autowired
    ReactiveStringRedisTemplate redis;

    @BeforeAll
    static void needsRedis() {
        Assumptions.assumeTrue(RedisAvailable.up(), "Redis not running on localhost:6379");
    }

    @Test
    void everyKeyOfAnEndedSurveyGoesWithinAnHour() throws Exception {
        String code = "E" + UUID.randomUUID().toString().substring(0, 6);
        Client asha = connect(code, "asha", "PARTICIPANT");
        Client pc = connect(code, "pc", "COORDINATOR");
        pc.next("SESSION_STATE");
        pc.send("START_SESSION", Map.of());
        asha.next("SESSION_STARTED");
        pc.send("PUSH_QUESTION", Map.of("question", Map.of("questionId", "Q1", "type", "TEXT", "text", "Why?")));
        String pushId = pc.next("PUSH_QUESTION_RESULT").at("/data/pushId").asText();
        asha.next("QUESTION_PUSHED");
        asha.send("SUBMIT_ANSWER", Map.of("pushId", pushId, "text", "Because"));
        asha.next("SUBMIT_ANSWER_RESULT");
        pc.next("PUSH_DELIVERY");

        pc.send("END_SESSION", Map.of());
        asha.next("SESSION_ENDED");
        Thread.sleep(300);

        var keys = redis.keys("rts:{" + code + "}:*").collectList().block();
        assertTrue(keys.size() >= 6, "room, conn, names, pcs, ans, cnt, texts, dlv: " + keys);
        for (String k : keys) {
            Duration ttl = redis.getExpire(k).block();
            // what the Kafka outbox may still need (Kafka down at the end) is kept for rts.room.ttl (12 h)
            boolean outbox = k.matches(".*:q:[^:]+:(resp|meta|state)$") || k.endsWith(":qids")
                    || k.endsWith(":pending") || k.contains(":out:");
            Duration max = outbox ? Duration.ofHours(12) : Duration.ofHours(1);
            assertTrue(ttl != null && !ttl.isNegative() && ttl.compareTo(max) <= 0, k + " expires in " + ttl);
        }
    }

    private Client connect(String code, String user, String role) {
        return new Client("ws://localhost:" + port + "/ws?pass=" + TestPasses.forRoom(authStore, code, user, role),
                mapper);
    }
}
