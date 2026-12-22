package com.igot.cb.rtsapi.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.JwtIdentityVerifier;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.FakeBatchRepository;
import com.igot.cb.rtsapi.FakeQuestionGroupRepository;
import com.igot.cb.rtsapi.TestBatches;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUserResolver;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.events.InMemoryCassandra;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredInteraction;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredQuestion;
import com.igot.cb.rtsapi.service.ReportService;
import com.igot.cb.rtsapi.service.SourceResolver;
import com.igot.cb.rtsapi.support.IdGenerator;
import com.igot.cb.rtsapi.validation.QuestionGroupValidator;
import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

/** POST /rts/v1/live-interaction/report through HTTP: who may download it, only once the run ended, and the zip. */
class ReportControllerTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final String ISSUER = "https://igot.example/auth/realms/sunbird";
    static final Instant V1 = Instant.parse("2026-12-01T10:00:00Z");
    static final String PROGRAM_JSON = """
            { "identifier": "do_100", "name": "Karmayogi Kartavya Karyakram", "createdBy": "cc1",
              "batchSettings": [ { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] } ],
              "children": [ { "identifier": "do_300", "primaryCategory": "Offline Session" } ] }
            """;
    static final String IDS =
            "\"programId\": \"do_100\", \"batchId\": \"b1\", \"sessionId\": \"do_300\", \"rtsQuestionGroupId\": \"do_g1\"";
    static final String BODY = "{\"request\": {" + IDS + ", \"reportType\": \"RESPONDENTS\"}}";
    static final String RESULTS_BODY = "{\"request\": {" + IDS + ", \"reportType\": \"QUESTION_RESULTS\"}}";
    static final String SUMMARY_BODY = "{\"request\": {" + IDS + "}}";
    static KeyPair keys;

    final FakeQuestionGroupRepository groups = new FakeQuestionGroupRepository();
    /** Every rts_response read, by the properties it was made with. */
    final List<Map<String, Object>> reads = new java.util.ArrayList<>();
    final InMemoryCassandra cassandra = new InMemoryCassandra() {
        @Override
        public reactor.core.publisher.Flux<Map<String, Object>> getRecordsByProperties(String keyspace, String table,
                Map<String, Object> propertyMap, List<String> fields, Integer limit) {
            reads.add(Map.copyOf(propertyMap));
            return super.getRecordsByProperties(keyspace, table, propertyMap, fields, limit);
        }
    };
    /** What the report read limiter's Redis counter returns (calls in this window). */
    final java.util.concurrent.atomic.AtomicLong reportCalls = new java.util.concurrent.atomic.AtomicLong();
    final Map<String, RtsSessionRepositoryImpl.RtsSessionRecord> launchRows = new HashMap<>();
    final Map<String, BatchView> batchRows = new HashMap<>();
    final Map<String, String> members = Map.of("pc1", "PROGRAM_COORDINATOR", "nlt1", "NATIONAL_LEAD_TRAINER",
            "nlt2", "NATIONAL_LEAD_TRAINER");
    final UUID q1 = new IdGenerator().questionId();
    final UUID q2 = new IdGenerator().questionId();
    WebTestClient client;

    @BeforeAll
    static void keys() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("RSA");
        g.initialize(2048);
        keys = g.generateKeyPair();
    }

    @BeforeEach
    void setUp() throws Exception {
        RtsApiSettings settings = TestSettings.settings();
        RtsSettings.Jwt jwt = new RtsSettings.Jwt("", Base64.getEncoder().encodeToString(keys.getPublic().getEncoded()),
                "", ISSUER, "", "");
        RtsSettings rts = new RtsSettings(null, null, null, null,
                new RtsSettings.Auth(jwt, Duration.ofSeconds(60), "/rts/ws"), null);
        RequestUserResolver users = new RequestUserResolver(new JwtIdentityVerifier(rts), settings);
        ProgramView program = ProgramView.of(MAPPER.readTree(PROGRAM_JSON), MAPPER);
        batchRows.put("b1", TestBatches.ended("do_100", "b1", "nlt1", List.of()));
        RtsSessionRepositoryImpl launches = new RtsSessionRepositoryImpl(null, settings) {
            @Override
            public Mono<RtsSessionRecord> findRtsSession(String programId, String sessionId, String batchId, String groupId) {
                return Mono.justOrEmpty(launchRows.get(programId + "|" + sessionId + "|" + batchId + "|" + groupId));
            }

            @Override
            public Mono<Void> insertRtsSession(RtsSessionRecord launch) {
                return Mono.error(new UnsupportedOperationException());
            }

            @Override
            public Mono<Void> endRtsSession(String p, String s, String b, String g, RtsSessionRepositoryImpl.RunEnd end) {
                return Mono.error(new UnsupportedOperationException());
            }
        };
        FakeBatchRepository batches = new FakeBatchRepository(
                (p, b) -> Mono.justOrEmpty("do_100".equals(p) ? batchRows.get(b) : null));
        ReportService service = new ReportService((id, session) -> Mono.just(program), (p, token) -> Mono.just(members),
                batches, groups, launches, cassandra, new AccessPolicy(settings), new QuestionGroupValidator(settings),
                MAPPER, settings, new SourceResolver((id, session) -> Mono.just(program), batches, groups,
                        id -> Mono.empty(),
                        MAPPER));
        org.springframework.data.redis.core.ReactiveStringRedisTemplate redis =
                org.mockito.Mockito.mock(org.springframework.data.redis.core.ReactiveStringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        org.springframework.data.redis.core.ReactiveHashOperations<String, Object, Object> hash =
                org.mockito.Mockito.mock(org.springframework.data.redis.core.ReactiveHashOperations.class);
        org.mockito.Mockito.when(redis.opsForHash()).thenReturn(hash);
        org.mockito.Mockito.when(hash.increment(org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyLong()))
                .thenAnswer(i -> Mono.just(reportCalls.incrementAndGet()));
        org.mockito.Mockito.when(redis.expire(org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.any(Duration.class))).thenReturn(Mono.just(true));
        client = WebTestClient.bindToController(new ReportController(users,
                new com.igot.cb.rtsapi.support.RateLimiter(redis, settings), service, settings)).build();

        // a Content Creator's interaction of session do_300, run in batch b1 (it may be reused from another session)
        groups.store(new StoredInteraction("do_100", "do_300", "do_g1", null, "Design Understanding", null, null,
                "LOCKED",
                "cc1", V1, "cc1", V1), List.of(
                new StoredQuestion(q1, "SINGLE", "GRADED", """
                        {"text":"Which principle?","options":[{"id":"o1","text":"Integrity"},
                         {"id":"o2","text":"Neutrality"}],"correctOptionIds":["o2"]}""", null, "ACTIVE", V1),
                new StoredQuestion(q2, "TEXT", null, "{\"text\":\"In one line?\"}", 200, "ACTIVE", V1)));
        answer(q1, "u1", "Asha", "{\"choice\":[\"o2\"]}", true);
        answer(q1, "u2", "Ravi", "{\"choice\":[\"o1\"]}", false);
        answer(q2, "u1", "Asha", "{\"text\":\"Listen first\"}", null);
    }

    void answer(UUID question, String user, String name, String answer, Boolean correct) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(Constants.PROGRAM_ID, "do_100");
        row.put(Constants.BATCH_ID, "b1");
        row.put(Constants.SESSION_ID, "do_300");
        row.put(Constants.GROUP_ID, "do_g1");
        row.put(Constants.QUESTION_ID, question);
        row.put(Constants.USER_ID, user);
        row.put(Constants.USER_NAME, name);
        row.put(Constants.ANSWER, answer);
        row.put(Constants.IS_CORRECT, correct);
        row.put(Constants.ANSWERED_ON, V1);
        cassandra.insertRecord("ks", Constants.TABLE_RTS_RESPONSE, row).block();
    }

    void launch(String liveStatus) {
        launchRows.put("do_100|do_300|b1|do_g1", new RtsSessionRepositoryImpl.RtsSessionRecord("do_100", "do_300", "b1", "do_g1",
                "do_100", "do_300", "123456", liveStatus, "pc1", V1, null, null));
    }

    static String token(String userId, List<String> roles) throws Exception {
        JWTClaimsSet claims = new JWTClaimsSet.Builder().subject("f:kc-1:" + userId).claim("name", "User " + userId)
                .claim("user_roles", roles).issuer(ISSUER).expirationTime(new Date(System.currentTimeMillis() + 600_000))
                .build();
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).type(JOSEObjectType.JWT).build(),
                claims);
        jwt.sign(new RSASSASigner(keys.getPrivate()));
        return jwt.serialize();
    }

    EntityExchangeResult<byte[]> post(String token, String body, int status) {
        return post("/rts/v1/live-interaction/report", token, body, status);
    }

    EntityExchangeResult<byte[]> post(String path, String token, String body, int status) {
        return client.post().uri(path).contentType(MediaType.APPLICATION_JSON)
                .header("x-authenticated-user-token", token).bodyValue(body).exchange()
                .expectStatus().isEqualTo(status).expectBody().returnResult();
    }

    JsonNode error(String token, String body, int status) throws Exception {
        return json("/rts/v1/live-interaction/report", "api.rts.live-interaction.report", token, body, status);
    }

    JsonNode json(String path, String apiId, String token, String body, int status) throws Exception {
        EntityExchangeResult<byte[]> r = post(path, token, body, status);
        assertTrue(MediaType.APPLICATION_JSON.isCompatibleWith(r.getResponseHeaders().getContentType()));
        JsonNode n = MAPPER.readTree(r.getResponseBody());
        assertEquals(apiId, n.path("id").asText());
        return n;
    }

    JsonNode summary(String token, int status) throws Exception {
        return json("/rts/v1/live-interaction/report/summary", "api.rts.live-interaction.report.summary", token,
                SUMMARY_BODY, status);
    }

    JsonNode respondents(String token, String extra, int status) throws Exception {
        return json("/rts/v1/live-interaction/report/respondents", "api.rts.live-interaction.report.respondents",
                token, "{\"request\": {" + IDS + extra + "}}", status);
    }

    static String csv(EntityExchangeResult<byte[]> r) {
        byte[] b = r.getResponseBody();
        assertEquals((byte) 0xEF, b[0], "UTF-8 BOM");
        return new String(b, 3, b.length - 3, StandardCharsets.UTF_8);
    }

    @Test
    void afterTheSessionEndedTheCoordinatorDownloadsEachCsvOnItsOwn() throws Exception {
        launch("ENDED");
        String pc = token("pc1", List.of("PROGRAM_COORDINATOR"));
        EntityExchangeResult<byte[]> r = post(pc, BODY, 200);
        assertTrue(r.getResponseHeaders().getContentType().isCompatibleWith(MediaType.parseMediaType("text/csv")));
        assertEquals("attachment; filename=\"rts_b1_do_g1_respondents.csv\"",
                r.getResponseHeaders().getFirst(HttpHeaders.CONTENT_DISPOSITION));
        String respondents = csv(r);
        assertTrue(respondents.startsWith("Program Name,Program ID,Batch ID,User ID,Participant,Q no,"), respondents);
        assertTrue(respondents.contains("Karmayogi Kartavya Karyakram,do_100,b1,u1,Asha,1,Which principle?,"
                + "Single choice,Graded,Neutrality,Yes,2026-12-01T15:30:00\n"), respondents);
        assertTrue(respondents.contains("Karmayogi Kartavya Karyakram,do_100,b1,u1,Asha,2,In one line?,Open-ended,"
                + "Poll,Listen first,,2026-12-01T15:30:00\n"), respondents);

        EntityExchangeResult<byte[]> q = post(pc, RESULTS_BODY.replace("QUESTION_RESULTS", "question_results"), 200);
        assertEquals("attachment; filename=\"rts_b1_do_g1_question_results.csv\"",
                q.getResponseHeaders().getFirst(HttpHeaders.CONTENT_DISPOSITION));
        String results = csv(q);
        assertTrue(results.startsWith("Batch ID,Q no,Question,Type,Mode,Answer / option,Responses,Share %,Is correct\n"));
        assertTrue(results.contains("b1,1,Which principle?,Single choice,Graded,Integrity,1,50,No\n"), results);
        assertTrue(results.contains("b1,2,In one line?,Open-ended,Poll,(free text - see respondents file),1,100,\n"),
                results);
    }

    @Test
    void theReportTypeMustBeOneOfTheTwoFiles() throws Exception {
        launch("ENDED");
        String pc = token("pc1", List.of("PROGRAM_COORDINATOR"));
        assertEquals("reportType: must be RESPONDENTS or QUESTION_RESULTS",
                error(pc, SUMMARY_BODY, 400).path("params").path("errmsg").asText());
        assertEquals("RTS_INVALID_REQUEST", error(pc, BODY.replace("RESPONDENTS", "ZIP"), 400)
                .path("params").path("err").asText());
    }

    @Test
    void theSummaryHasTheRunAndTheQuestionCards() throws Exception {
        launch("ENDED");
        JsonNode r = summary(token("pc1", List.of("PROGRAM_COORDINATOR")), 200).path("result");
        assertEquals("do_g1", r.path("rtsQuestionGroupId").asText());
        assertEquals("Design Understanding", r.path("title").asText());
        assertEquals("ENDED", r.path("liveStatus").asText());
        assertEquals(2, r.path("questionCount").asInt());
        assertEquals(2, r.path("responderCount").asInt());
        JsonNode q1 = r.path("questions").get(0);
        assertEquals(1, q1.path("questionNo").asInt());
        assertEquals(2, q1.path("responseCount").asInt(), q1.toString());
        assertEquals(50, q1.path("correctPercent").asInt());
        assertEquals("Integrity", q1.path("options").get(0).path("text").asText());
        assertEquals(1, q1.path("options").get(1).path("count").asInt());
        assertTrue(q1.path("options").get(1).path("correct").asBoolean());
        JsonNode q2 = r.path("questions").get(1);
        assertEquals("TEXT", q2.path("type").asText());
        assertEquals("Asha", q2.path("textAnswers").get(0).path("name").asText());
        assertEquals("Listen first", q2.path("textAnswers").get(0).path("text").asText());
    }

    @Test
    void whoRespondedListsTheLearnersOfOneOption() throws Exception {
        launch("ENDED");
        String pc = token("pc1", List.of("PROGRAM_COORDINATOR"));
        JsonNode all = respondents(pc, ", \"questionId\": \"" + q1 + "\"", 200).path("result");
        assertEquals(2, all.path("count").asInt());
        assertEquals(2, all.path("responderGroups").size(), "one group per option");
        JsonNode o1 = respondents(pc, ", \"questionId\": \"" + q1 + "\", \"optionId\": \"o1\"", 200).path("result");
        assertEquals(1, o1.path("count").asInt());
        assertEquals(2, o1.path("responseCount").asInt());
        assertEquals("A", o1.at("/responderGroups/0/label").asText());
        JsonNode ravi = o1.at("/responderGroups/0/respondents").get(0);
        assertEquals("u2", ravi.path("userId").asText());
        assertEquals("Ravi", ravi.path("name").asText());
        assertEquals("Integrity", ravi.path("choice").get(0).path("text").asText());
        assertEquals(false, ravi.path("isCorrect").asBoolean(true));

        assertEquals("RTS_NOT_FOUND", respondents(pc, ", \"questionId\": \"" + q1 + "\", \"optionId\": \"o9\"", 404)
                .path("params").path("err").asText(), "not an option of the question");
        assertEquals("RTS_NOT_FOUND", respondents(pc, ", \"questionId\": \"" + new IdGenerator().questionId() + "\"",
                404).path("params").path("err").asText(), "not a question of the interaction");
        assertEquals("RTS_INVALID_REQUEST", respondents(pc, ", \"questionId\": \"x\"", 400)
                .path("params").path("err").asText());
        assertEquals("RTS_INVALID_REQUEST", respondents(pc, ", \"questionId\": \"" + q2 + "\", \"optionId\": \"o1\"",
                400).path("params").path("err").asText(), "optionId on an open-ended question");
        assertEquals("RTS_INVALID_REQUEST", respondents(pc, ", \"questionId\": \"" + q1 + "\", \"word\": \"seva\"",
                400).path("params").path("err").asText(), "word on a choice question");
    }

    @Test
    void theTabAndWhoRespondedAreAlsoOnlyForBatchManagersAfterTheSessionEnded() throws Exception {
        String pc = token("pc1", List.of("PROGRAM_COORDINATOR"));
        assertEquals("RTS_SESSION_NOT_ENDED", summary(pc, 409).path("params").path("err").asText());
        assertEquals("RTS_SESSION_NOT_ENDED", respondents(pc, ", \"questionId\": \"" + q1 + "\"", 409)
                .path("params").path("err").asText());
        launch("ENDED");
        assertEquals("RTS_FORBIDDEN", summary(token("nlt2", List.of("PROGRAM_COORDINATOR")), 403)
                .path("params").path("err").asText());
        assertEquals("RTS_FORBIDDEN", respondents(token("u1", List.of("PUBLIC")), ", \"questionId\": \"" + q1 + "\"",
                403).path("params").path("err").asText());
    }

    @Test
    void aTrainerWithRightsOnTheBatchMayDownloadItOthersMayNot() throws Exception {
        launch("ENDED");
        post(token("nlt1", List.of("BP_PROGRAM_TRAINER", "PROGRAM_COORDINATOR")), BODY, 200);
        assertEquals("RTS_FORBIDDEN", error(token("nlt2", List.of("PROGRAM_COORDINATOR")), BODY, 403)
                .path("params").path("err").asText(), "a trainer of the program, not of this batch");
        assertEquals("RTS_FORBIDDEN", error(token("u1", List.of("PUBLIC")), BODY, 403)
                .path("params").path("err").asText(), "a learner");
    }

    @Test
    void beforeTheSessionEndsTheReportIsNotAvailable() throws Exception {
        String pc = token("pc1", List.of("PROGRAM_COORDINATOR"));
        JsonNode notLaunched = error(pc, BODY, 409);
        assertEquals("RTS_SESSION_NOT_ENDED", notLaunched.path("params").path("err").asText());
        assertEquals("Report will be available after the session ends",
                notLaunched.path("params").path("errmsg").asText());
        launch("LIVE");
        assertEquals("RTS_SESSION_NOT_ENDED", error(pc, BODY, 409).path("params").path("err").asText());
    }

    @Test
    void idsAreCheckedAndUnknownOnesAreNotFound() throws Exception {
        launch("ENDED");
        String pc = token("pc1", List.of("PROGRAM_COORDINATOR"));
        assertEquals("RTS_INVALID_REQUEST", error(pc, "{\"request\": {\"programId\": \"do_100\", "
                + "\"reportType\": \"RESPONDENTS\"}}", 400)
                .path("params").path("err").asText());
        assertEquals("RTS_INVALID_REQUEST", error(pc, BODY.replace("\"b1\"", "\"b1\", \"x\": 1"), 400)
                .path("params").path("err").asText(), "unknown field");
        assertEquals("RTS_NOT_FOUND", error(pc, BODY.replace("\"b1\"", "\"b7\""), 404)
                .path("params").path("err").asText(), "batch not in the program");
        assertEquals("RTS_NOT_FOUND", error(pc, BODY.replace("do_300", "do_399"), 404)
                .path("params").path("err").asText(), "session not in the program");
        assertEquals("RTS_UNAUTHORIZED", MAPPER.readTree(client.post().uri("/rts/v1/live-interaction/report")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(BODY).exchange().expectStatus().isUnauthorized()
                .expectBody().returnResult().getResponseBody()).path("params").path("err").asText());
    }

    @Test
    void whoRespondedReadsOnlyItsQuestionsRows() throws Exception {
        launch("ENDED");
        String pc = token("pc1", List.of("PROGRAM_COORDINATOR"));
        summary(pc, 200);
        assertTrue(!reads.get(reads.size() - 1).containsKey("question_id"), "the tab reads the whole run");
        JsonNode r = respondents(pc, ", \"questionId\": \"" + q2 + "\"", 200).path("result");
        Map<String, Object> read = reads.get(reads.size() - 1);
        assertEquals(q2, read.get("question_id"), "one slice of the partition");
        assertEquals(5, read.size(), "partition key + question_id");
        assertEquals(1, r.path("count").asInt());
        assertEquals("Asha", r.path("respondents").get(0).path("name").asText());
    }

    @Test
    void reportReadsAreRateLimitedPerUser() throws Exception {
        launch("ENDED");
        String pc = token("pc1", List.of("PROGRAM_COORDINATOR"));
        reportCalls.set(29);
        summary(pc, 200);
        assertEquals("RTS_TOO_MANY_REQUESTS", summary(pc, 429).path("params").path("err").asText(), "31st call");
        assertEquals("RTS_TOO_MANY_REQUESTS", respondents(pc, ", \"questionId\": \"" + q1 + "\"", 429)
                .path("params").path("err").asText());
        assertEquals("RTS_TOO_MANY_REQUESTS", error(pc, BODY, 429).path("params").path("err").asText());
    }
}
