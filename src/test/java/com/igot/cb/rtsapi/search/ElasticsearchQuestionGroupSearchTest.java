package com.igot.cb.rtsapi.search;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** #6 query and response handling against a local fake Elasticsearch (JDK HttpServer). */
class ElasticsearchQuestionGroupSearchTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final String HITS = """
            { "hits": { "total": 7, "hits": [
              { "_source": { "groupId": "do_1", "title": "T1", "programId": "do_100", "sessionId": "do_300", "createdBy": "cc1",
                             "createdOn": "2026-12-01T10:00:00.123Z" } },
              { "_source": { "groupId": "do_2", "title": "T2", "sessionId": "do_301", "createdBy": "cc3",
                             "createdOn": "not-a-date" } } ] } }
            """;

    HttpServer server;
    final List<String> paths = new ArrayList<>();
    final List<String> bodies = new ArrayList<>();
    final AtomicInteger calls = new AtomicInteger();

    /** Answers status / body; each request's path and body are recorded. */
    ElasticsearchQuestionGroupSearch search(int status, String body, int retries) throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            calls.incrementAndGet();
            paths.add(ex.getRequestMethod() + " " + ex.getRequestURI().getPath());
            bodies.add(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] out = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(status, out.length);
            ex.getResponseBody().write(out);
            ex.close();
        });
        server.start();
        RtsApiSettings s = TestSettings.settings();
        RtsApiSettings.Elasticsearch es = new RtsApiSettings.Elasticsearch(
                "http://127.0.0.1:" + server.getAddress().getPort(), "rts_question_group", "", "",
                Duration.ofSeconds(2), retries);
        return new ElasticsearchQuestionGroupSearch(new RtsApiSettings(s.roleClaim(), s.contentCreatorRoles(),
                s.allowDemoIdentity(), s.cassandra(), s.contentService(), es, s.limits(), s.rateLimit(), s.images(),
                s.timestampFormat(), s.search()));
    }

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void sendsTheContractQueryToTheAlias() throws Exception {
        QuestionGroupSearch.Page page = search(200, HITS, 0).search(new QuestionGroupSearch.Query("do_100", null, null, "cc1", 40, 20))
                .block(Duration.ofSeconds(5));
        assertEquals(List.of("POST /rts_question_group/_search"), paths);
        JsonNode q = MAPPER.readTree(bodies.get(0));
        assertEquals(40, q.at("/from").asInt());
        assertEquals(20, q.at("/size").asInt());
        JsonNode filter = q.at("/query/bool/filter");
        assertEquals(3, filter.size());
        assertEquals("do_100", filter.at("/0/term/programId").asText());
        assertEquals("[\"ACTIVE\",\"LOCKED\"]", filter.at("/1/terms/status").toString(),
                "launched (LOCKED) interactions stay listed");
        assertEquals("cc1", filter.at("/2/term/createdBy").asText());
        assertEquals("batchId", q.at("/query/bool/must_not/0/exists/field").asText());
        assertEquals("desc", q.at("/sort/0/createdOn").asText());
        assertEquals("asc", q.at("/sort/1/groupId").asText());
        assertEquals("[\"groupId\",\"title\",\"programId\",\"sessionId\",\"batchId\",\"createdBy\",\"createdOn\",\"status\"]",
                q.at("/_source").toString());

        assertEquals(7, page.totalCount());
        assertEquals(2, page.items().size());
        assertEquals(new QuestionGroupSearch.Hit("do_1", "T1", "do_100", "do_300", null, "cc1",
                Instant.parse("2026-12-01T10:00:00.123Z")), page.items().get(0));
        assertNull(page.items().get(1).createdOn(), "one bad date does not fail the page");
    }

    @Test
    void withoutCreatedByAllOfTheProgramIsSearched() throws Exception {
        search(200, HITS, 0).search(new QuestionGroupSearch.Query("do_100", null, null, null, 0, 20)).block(Duration.ofSeconds(5));
        JsonNode filter = MAPPER.readTree(bodies.get(0)).at("/query/bool/filter");
        assertEquals(2, filter.size());
        assertTrue(!filter.toString().contains("createdBy"), filter.toString());
    }

    @Test
    void withoutProgramIdOnlyTheUsersOwnAreSearchedInAllPrograms() throws Exception {
        search(200, HITS, 0).search(new QuestionGroupSearch.Query(null, null, null, "cc1", 0, 20)).block(Duration.ofSeconds(5));
        JsonNode q = MAPPER.readTree(bodies.get(0));
        JsonNode filter = q.at("/query/bool/filter");
        assertEquals(2, filter.size());
        assertTrue(!filter.toString().contains("programId"), filter.toString());
        assertEquals("[\"ACTIVE\",\"LOCKED\"]", filter.at("/0/terms/status").toString(),
                "launched (LOCKED) interactions stay listed");
        assertEquals("cc1", filter.at("/1/term/createdBy").asText());
        assertEquals("batchId", q.at("/query/bool/must_not/0/exists/field").asText(), "program-level only");
    }

    @Test
    void createdByAnyIsATermsFilter() throws Exception {
        search(200, HITS, 0).search(new QuestionGroupSearch.Query("do_100", null, null, null,
                java.util.Set.of("cc3", "cc1"), 0, 20)).block(Duration.ofSeconds(5));
        JsonNode filter = MAPPER.readTree(bodies.get(0)).at("/query/bool/filter");
        assertEquals(3, filter.size());
        assertEquals("[\"cc1\",\"cc3\"]", filter.at("/2/terms/createdBy").toString());
    }

    @Test
    void aBatchsInteractionsOfOneSessionAreSearchedWithoutTheProgramLevelFilter() throws Exception {
        search(200, HITS, 0).search(new QuestionGroupSearch.Query("do_100", "do_300", "b1", "pc1", 0, 20))
                .block(Duration.ofSeconds(5));
        JsonNode q = MAPPER.readTree(bodies.get(0));
        JsonNode filter = q.at("/query/bool/filter");
        assertEquals(5, filter.size());
        assertEquals("do_100", filter.at("/0/term/programId").asText());
        assertEquals("do_300", filter.at("/1/term/sessionId").asText());
        assertEquals("b1", filter.at("/2/term/batchId").asText());
        assertEquals("[\"ACTIVE\",\"LOCKED\"]", filter.at("/3/terms/status").toString(),
                "launched (LOCKED) interactions stay listed");
        assertEquals("pc1", filter.at("/4/term/createdBy").asText());
        assertTrue(q.at("/query/bool/must_not").isMissingNode(), "batch interactions are not excluded");
    }

    @Test
    void theBatchIdOfAHitIsRead() throws Exception {
        String body = "{\"hits\":{\"total\":1,\"hits\":[{\"_source\":{\"groupId\":\"do_9\",\"title\":\"B\","
                + "\"programId\":\"do_100\",\"sessionId\":\"do_300\",\"batchId\":\"b1\",\"createdBy\":\"pc1\"}}]}}";
        QuestionGroupSearch.Page page = search(200, body, 0)
                .search(new QuestionGroupSearch.Query("do_100", null, "b1", null, 0, 20)).block(Duration.ofSeconds(5));
        assertEquals("b1", page.items().get(0).batchId());
    }

    @Test
    void elasticsearch7TotalObjectIsRead() throws Exception {
        QuestionGroupSearch.Page page = search(200, "{\"hits\":{\"total\":{\"value\":3},\"hits\":[]}}", 0)
                .search(new QuestionGroupSearch.Query("do_100", null, null, null, 0, 20)).block(Duration.ofSeconds(5));
        assertEquals(3, page.totalCount());
        assertEquals(0, page.items().size());
    }

    @Test
    void serverErrorIsRetriedThenTryAgain() throws Exception {
        ElasticsearchQuestionGroupSearch s = search(500, "{\"error\":\"boom\"}", 2);
        RtsApiException e = assertThrows(RtsApiException.class,
                () -> s.search(new QuestionGroupSearch.Query("do_100", null, null, null, 0, 20)).block(Duration.ofSeconds(10)));
        assertEquals("RTS_TRY_AGAIN", e.code());
        assertEquals(3, calls.get(), "first call + 2 retries");
    }

    @Test
    void badRequestIsNotRetried() throws Exception {
        ElasticsearchQuestionGroupSearch s = search(400, "{\"error\":\"bad query\"}", 2);
        RtsApiException e = assertThrows(RtsApiException.class,
                () -> s.search(new QuestionGroupSearch.Query("do_100", null, null, null, 0, 20)).block(Duration.ofSeconds(10)));
        assertEquals("RTS_TRY_AGAIN", e.code());
        assertEquals(1, calls.get());
    }

    @Test
    void unreachableElasticsearchIsTryAgain() {
        // base URL http://localhost:1 (nothing listens), 0 retries
        ElasticsearchQuestionGroupSearch s = new ElasticsearchQuestionGroupSearch(TestSettings.settings());
        RtsApiException e = assertThrows(RtsApiException.class,
                () -> s.search(new QuestionGroupSearch.Query("do_100", null, null, null, 0, 20)).block(Duration.ofSeconds(10)));
        assertEquals("RTS_TRY_AGAIN", e.code());
    }

    @Test
    void aFoundDocumentGivesItsProgramAndSession() throws Exception {
        com.fasterxml.jackson.databind.ObjectMapper m = new com.fasterxml.jackson.databind.ObjectMapper();
        assertEquals(new QuestionGroupLocator.Location("do_1", "do_2"), ElasticsearchQuestionGroupSearch.location(
                m.readTree("{\"found\":true,\"_source\":{\"programId\":\"do_1\",\"sessionId\":\"do_2\"}}")));
        org.junit.jupiter.api.Assertions.assertNull(ElasticsearchQuestionGroupSearch.location(
                m.readTree("{\"found\":false}")));
        org.junit.jupiter.api.Assertions.assertNull(ElasticsearchQuestionGroupSearch.location(
                m.readTree("{\"found\":true,\"_source\":{\"programId\":\"do_1\"}}")), "no session");
    }
}
