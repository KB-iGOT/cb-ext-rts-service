package com.igot.cb.rtsapi.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.JwtIdentityVerifier;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.FakeBatchRepository;
import com.igot.cb.rtsapi.FakeRtsSessions;
import com.igot.cb.rtsapi.FakeQuestionGroupRepository;
import com.igot.cb.rtsapi.TestBatches;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUserResolver;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.CoordinatorClient;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer;
import com.igot.cb.rtsapi.search.QuestionGroupSearch;
import com.igot.cb.rtsapi.service.QuestionGroupService;
import com.igot.cb.rtsapi.search.QuestionGroupLocator;
import com.igot.cb.rtsapi.service.SourceResolver;
import com.igot.cb.rtsapi.support.IdGenerator;
import com.igot.cb.rtsapi.support.RateLimiter;
import com.igot.cb.rtsapi.validation.QuestionGroupValidator;
import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.PlainJWT;
import com.nimbusds.jwt.SignedJWT;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveHashOperations;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

/** #1 Create through HTTP: real token check (RS256), real validation and access rules; fakes for the stores. */
class QuestionGroupControllerTest {

    static final String ISSUER = "https://igot.example/auth/realms/sunbird";
    static final String PROGRAM_JSON = """
            { "identifier": "do_100", "status": "Draft", "channel": "org1", "createdBy": "cc1",
              "creatorContacts": "[{\\"id\\":\\"cc3\\"}]",
              "batchSettings": [ { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] } ],
              "children": [ { "identifier": "do_200", "primaryCategory": "Course Unit", "children": [
                  { "identifier": "do_300", "primaryCategory": "Offline Session", "sessionResources": [ {}, {} ] },
                  { "identifier": "do_301", "primaryCategory": "Offline Session", "sessionResources": [ {}, {}, {} ] }
              ] } ] }
            """;
    static final String VALID = """
            { "request": { "programId": "do_100", "sessionId": "do_300", "title": "Design Understanding",
              "description": "Session check-in",
              "questions": [
                { "type": "SINGLE", "mode": "GRADED", "text": "Which principle?",
                  "options": [ { "id": "o1", "text": "Integrity" }, { "id": "o2", "text": "Neutrality" } ],
                  "correctOptionIds": ["o2"] },
                { "type": "WORD_CLOUD", "text": "One word for today", "maxChars": 20 } ] } }
            """;

    static KeyPair keys;
    static KeyPair otherKeys;
    static final ObjectMapper MAPPER = new ObjectMapper();

    FakeQuestionGroupRepository repo = new FakeQuestionGroupRepository();
    /** The library index's answer by group id (QuestionGroupLocator). */
    final Map<String, QuestionGroupLocator.Location> locations = new HashMap<>();
    List<QuestionGroupRepositoryImpl.GroupRow> savedGroups = repo.savedGroups;
    List<List<QuestionGroupRepositoryImpl.QuestionRow>> savedQuestions = repo.savedQuestions;
    final List<QuestionGroupIndexer.GroupDocument> indexed = new ArrayList<>();
    final AtomicReference<Function<String, Mono<ProgramView>>> programs = new AtomicReference<>();
    final AtomicReference<Long> redisCount = new AtomicReference<>(1L);
    /** Calls to ProgramClient.readProgram (counted when called, before anything subscribes). */
    final AtomicInteger programCalls = new AtomicInteger();
    /** #6 library: records each search call and answers with libraryResult. */
    final List<List<Object>> searches = new ArrayList<>();
    /** #6 library: every query as sent (sessionId and batchId included). */
    final List<QuestionGroupSearch.Query> queries = new ArrayList<>();
    Mono<QuestionGroupSearch.Page> libraryResult = Mono.just(new QuestionGroupSearch.Page(0, List.of()));
    final QuestionGroupSearch library = q -> {
        queries.add(q);
        searches.add(java.util.Arrays.asList(q.programId(), q.createdBy(), q.from(), q.size()));
        return libraryResult;
    };
    /** cb-ext coordinators of do_100 (userId -> role code); calls counted. */
    final Map<String, String> members = new HashMap<>(Map.of("pc1", "PROGRAM_COORDINATOR",
            "nlt1", "NATIONAL_LEAD_TRAINER", "smt1", "STATE_MASTER_TRAINER"));
    final AtomicInteger coordinatorCalls = new AtomicInteger();
    final AtomicReference<RuntimeException> coordinatorError = new AtomicReference<>();
    final CoordinatorClient coordinatorClient = (programId, userToken) -> {
        coordinatorCalls.incrementAndGet();
        return coordinatorError.get() != null ? Mono.error(coordinatorError.get())
                : Mono.just(Map.copyOf(members));
    };
    /** course_batch rows of do_100, by batchId. */
    final Map<String, BatchView> batchRows = new HashMap<>();
    final FakeRtsSessions launches = new FakeRtsSessions();
    final BatchRepositoryImpl batchRepository = new FakeBatchRepository((programId, batchId) -> Mono.justOrEmpty(
            "do_100".equals(programId) ? batchRows.get(batchId) : null));
    WebTestClient client;

    @BeforeAll
    static void keys() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("RSA");
        g.initialize(2048);
        keys = g.generateKeyPair();
        otherKeys = g.generateKeyPair();
    }

    @BeforeEach
    void setUp() throws Exception {
        ProgramView program = ProgramView.of(MAPPER.readTree(PROGRAM_JSON), MAPPER);
        programs.set(id -> Mono.just(program));
        // b1: an NLT's batch, b2: the PC's batch, b9: the PC's ended batch
        batchRows.put("b1", TestBatches.running("do_100", "b1", "nlt1", List.of("smt1")));
        batchRows.put("b2", TestBatches.upcoming("do_100", "b2", "pc1", List.of()));
        batchRows.put("b9", TestBatches.ended("do_100", "b9", "pc1", List.of()));
        client = client(TestSettings.settings());
    }

    WebTestClient client(RtsApiSettings settings) throws Exception {
        RtsSettings.Jwt jwt = new RtsSettings.Jwt("", Base64.getEncoder().encodeToString(keys.getPublic().getEncoded()),
                "", ISSUER, "", "");
        RtsSettings rts = new RtsSettings(null, null, null, null,
                new RtsSettings.Auth(jwt, Duration.ofSeconds(60), "/rts/ws"), null);
        RequestUserResolver users = new RequestUserResolver(new JwtIdentityVerifier(rts), settings);

        ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ReactiveHashOperations<String, Object, Object> hash = mock(ReactiveHashOperations.class);
        when(redis.opsForHash()).thenReturn(hash);
        when(hash.increment(anyString(), any(), anyLong())).thenAnswer(i -> Mono.just(redisCount.get()));
        when(redis.expire(anyString(), any(Duration.class))).thenReturn(Mono.just(true));

        ProgramClient programClient = (id, session) -> {
            programCalls.incrementAndGet();
            return Mono.defer(() -> programs.get().apply(id));
        };
        QuestionGroupIndexer indexer = d -> {
            indexed.add(d);
            return Mono.empty();
        };
        QuestionGroupService service = new QuestionGroupService(new QuestionGroupValidator(settings), programClient,
                new AccessPolicy(settings), repo, indexer, library, new IdGenerator(), MAPPER, settings,
                coordinatorClient, batchRepository, new SourceResolver(programClient, batchRepository, repo,
                        id -> Mono.justOrEmpty(locations.get(id)), MAPPER), launches);
        return WebTestClient.bindToController(
                new QuestionGroupController(users, new RateLimiter(redis, settings), service, settings)).build();
    }

    static String token(String userId, List<String> roles) throws Exception {
        return token(keys, userId, roles, ISSUER, new Date(System.currentTimeMillis() + 600_000));
    }

    static String token(KeyPair kp, String userId, List<String> roles, String iss, Date exp) throws Exception {
        JWTClaimsSet claims = new JWTClaimsSet.Builder().subject("f:kc-1:" + userId).claim("name", "User " + userId)
                .claim("user_roles", roles).issuer(iss).expirationTime(exp).build();
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).type(JOSEObjectType.JWT).build(),
                claims);
        jwt.sign(new RSASSASigner(kp.getPrivate()));
        return jwt.serialize();
    }

    JsonNode post(String token, String body, int status) throws Exception {
        return post(token, body, status, MediaType.APPLICATION_JSON, null);
    }

    JsonNode post(String token, String body, int status, MediaType type, String requestId) throws Exception {
        WebTestClient.RequestBodySpec spec = client.post().uri("/rts/v1/question-group").contentType(type);
        if (token != null) {
            spec.header("x-authenticated-user-token", token);
        }
        if (requestId != null) {
            spec.header("X-Request-ID", requestId);
        }
        byte[] bytes = spec.bodyValue(body).exchange().expectStatus().isEqualTo(status)
                .expectBody().returnResult().getResponseBody();
        return MAPPER.readTree(bytes);
    }

    String cc() throws Exception {
        return token("cc1", List.of("CONTENT_CREATOR"));
    }

    static void assertError(JsonNode r, String code) {
        assertEquals("FAILED", r.at("/params/status").asText());
        assertEquals(code, r.at("/params/err").asText(), r.toString());
        assertEquals("api.rts.group.create", r.at("/id").asText());
    }

    // ── success ──────────

    @Test
    void createsGroupWithQuestionsInOrder() throws Exception {
        JsonNode r = post(cc(), VALID, 200);
        assertEquals("api.rts.group.create", r.at("/id").asText());
        assertEquals("v1", r.at("/ver").asText());
        assertEquals("OK", r.at("/responseCode").asText());
        assertEquals("SUCCESSFUL", r.at("/params/status").asText());
        assertTrue(r.at("/params/err").isNull());
        String groupId = r.at("/result/rtsQuestionGroupId").asText();
        assertTrue(groupId.matches("do_\\d{19}"), groupId);
        assertEquals("do_100", r.at("/result/programId").asText());
        assertEquals("do_300", r.at("/result/sessionId").asText());
        assertTrue(r.at("/result/batchId").isNull());
        assertEquals(2, r.at("/result/questionCount").asInt());
        assertTrue(r.at("/result/link").isMissingNode(), "no link object any more");

        QuestionGroupRepositoryImpl.GroupRow g = savedGroups.get(0);
        assertEquals(groupId, g.groupId());
        assertEquals("do_100", g.programId());
        assertEquals("do_300", g.sessionId());
        assertNull(g.batchId(), "Content Creator interaction: no batch");
        assertEquals("cc1", g.createdBy(), "creator from the token");
        assertEquals("ACTIVE", g.status());
        assertNull(g.sourceGroupId());
        assertEquals(r.at("/result/updatedOn").asText(), g.createdOn().toString());

        List<QuestionGroupRepositoryImpl.QuestionRow> qs = savedQuestions.get(0);
        assertEquals(2, qs.size());
        assertTrue(qs.get(0).questionId().timestamp() < qs.get(1).questionId().timestamp(), "timeuuid order");
        assertEquals("SINGLE", qs.get(0).type());
        assertEquals("GRADED", qs.get(0).mode());
        JsonNode body0 = MAPPER.readTree(qs.get(0).body());
        assertEquals("Which principle?", body0.at("/text").asText());
        assertEquals("o2", body0.at("/correctOptionIds/0").asText());
        assertEquals(2, body0.at("/options").size());
        assertEquals(20, qs.get(1).maxChars());
        assertNull(qs.get(1).mode());
        assertEquals("{\"text\":\"One word for today\"}", qs.get(1).body());

        // response questions: same order, ids = the stored timeuuids (so the editor can PATCH straight away)
        JsonNode rq = r.at("/result/questions");
        assertEquals(2, rq.size());
        assertEquals(qs.get(0).questionId().toString(), rq.get(0).at("/questionId").asText());
        assertEquals(qs.get(1).questionId().toString(), rq.get(1).at("/questionId").asText());
        assertEquals("SINGLE", rq.get(0).at("/type").asText());
        assertEquals("GRADED", rq.get(0).at("/mode").asText());
        assertEquals("Which principle?", rq.get(0).at("/text").asText());
        assertEquals("Integrity", rq.get(0).at("/options/0/text").asText());
        assertTrue(rq.get(0).at("/options/0/imageUrl").isNull());
        assertTrue(rq.get(0).at("/questionImageUrl").isNull());
        assertEquals("o2", rq.get(0).at("/correctOptionIds/0").asText());
        assertEquals("WORD_CLOUD", rq.get(1).at("/type").asText());
        assertTrue(rq.get(1).at("/mode").isNull());
        assertEquals(0, rq.get(1).at("/options").size());
        assertEquals(20, rq.get(1).at("/maxChars").asInt());

        QuestionGroupIndexer.GroupDocument d = indexed.get(0);
        assertEquals(groupId, d.groupId());
        assertEquals("do_300", d.sessionId());
        assertNull(d.batchId());
        assertEquals("Design Understanding", d.title());
        assertEquals("Session check-in", d.description());
        assertEquals("cc1", d.createdBy());
        assertEquals("ACTIVE", d.status());
    }

    @Test
    void imagesAreStoredInTheBodyAndReturned() throws Exception {
        String body = VALID
                .replace("\"text\": \"Which principle?\",",
                        "\"text\": \"Which principle?\", \"questionImageUrl\": \"https://bucket.example/rts/q1.png\",")
                .replace("{ \"id\": \"o1\", \"text\": \"Integrity\" }",
                        "{ \"id\": \"o1\", \"text\": \"Integrity\", \"imageUrl\": \"https://bucket.example/rts/o1.png\" }");
        JsonNode r = post(cc(), body, 200);
        assertEquals("https://bucket.example/rts/q1.png", r.at("/result/questions/0/questionImageUrl").asText());
        assertEquals("https://bucket.example/rts/o1.png", r.at("/result/questions/0/options/0/imageUrl").asText());
        JsonNode stored = MAPPER.readTree(savedQuestions.get(0).get(0).body());
        assertEquals("https://bucket.example/rts/q1.png", stored.at("/questionImageUrl").asText());
        assertEquals("https://bucket.example/rts/o1.png", stored.at("/options/0/imageUrl").asText());
        assertTrue(stored.at("/options/1/imageUrl").isMissingNode(), "no image: field not written");
    }

    @Test
    void unsafeImageUrlIs400AndNothingIsSaved() throws Exception {
        String body = VALID.replace("\"text\": \"Which principle?\",",
                "\"text\": \"Which principle?\", \"questionImageUrl\": \"javascript:alert(1)\",");
        JsonNode r = post(cc(), body, 400);
        assertError(r, "RTS_INVALID_REQUEST");
        assertTrue(r.at("/params/errmsg").asText().contains("questionImageUrl"));
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void creatorFromCreatorContactsMayCreate() throws Exception {
        post(token("cc3", List.of("CONTENT_CREATOR")), VALID, 200);
    }

    @Test
    void validRequestIdIsEchoedOtherwiseReplaced() throws Exception {
        assertEquals("req-123", post(cc(), VALID, 200, MediaType.APPLICATION_JSON, "req-123").at("/params/msgid").asText());
        String replaced = post(cc(), VALID, 200, MediaType.APPLICATION_JSON, "<script>").at("/params/msgid").asText();
        assertNotEquals("<script>", replaced);
        UUID.fromString(replaced);
    }

    // ── authentication (401) ──────────

    @Test
    void missingOrBrokenTokenIs401() throws Exception {
        assertError(post(null, VALID, 401), "RTS_UNAUTHORIZED");
        assertError(post("", VALID, 401), "RTS_UNAUTHORIZED");
        assertError(post("not-a-jwt", VALID, 401), "RTS_UNAUTHORIZED");
        assertError(post("x".repeat(9000), VALID, 401), "RTS_UNAUTHORIZED");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void expiredWrongIssuerWrongKeyOrUnsignedTokenIs401() throws Exception {
        Date past = new Date(System.currentTimeMillis() - 600_000);
        Date future = new Date(System.currentTimeMillis() + 600_000);
        List<String> cc = List.of("CONTENT_CREATOR");
        assertError(post(token(keys, "cc1", cc, ISSUER, past), VALID, 401), "RTS_UNAUTHORIZED");
        assertError(post(token(keys, "cc1", cc, "https://evil.example/realms/x", future), VALID, 401), "RTS_UNAUTHORIZED");
        assertError(post(token(otherKeys, "cc1", cc, ISSUER, future), VALID, 401), "RTS_UNAUTHORIZED");
        String none = new PlainJWT(new JWTClaimsSet.Builder().subject("f:kc:cc1").claim("user_roles", cc)
                .issuer(ISSUER).expirationTime(future).build()).serialize();
        assertError(post(none, VALID, 401), "RTS_UNAUTHORIZED");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void bearerPrefixIsAccepted() throws Exception {
        post("Bearer " + cc(), VALID, 200);
    }

    @Test
    void unsignedTokenIs401() throws Exception {
        // alg "none": only RS256 tokens signed by the realm key are accepted
        String claims = "{\"sub\":\"f:kc:cc1\",\"iss\":\"" + ISSUER + "\",\"user_roles\":[\"CONTENT_CREATOR\"],"
                + "\"exp\":" + (System.currentTimeMillis() / 1000 + 600) + "}";
        java.util.Base64.Encoder b64 = java.util.Base64.getUrlEncoder().withoutPadding();
        String unsigned = b64.encodeToString("{\"alg\":\"none\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + "." + b64.encodeToString(claims.getBytes(java.nio.charset.StandardCharsets.UTF_8)) + ".";
        assertError(post(unsigned, VALID, 401), "RTS_UNAUTHORIZED");
    }

    // ── authorization (403) ──────────

    @Test
    void creatorWithoutContentCreatorRoleIs403() throws Exception {
        assertError(post(token("cc1", List.of("PUBLIC", "PROGRAM_COORDINATOR")), VALID, 403), "RTS_FORBIDDEN");
    }

    @Test
    void contentCreatorOfAnotherProgramIs403() throws Exception {
        assertError(post(token("cc9", List.of("CONTENT_CREATOR")), VALID, 403), "RTS_FORBIDDEN");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void rolesInTheBodyAreIgnored() throws Exception {
        String body = VALID.replace("\"title\"", "\"createdBy\": \"cc1\", \"title\"");
        assertError(post(token("cc9", List.of("CONTENT_CREATOR")), body, 400), "RTS_INVALID_REQUEST");
    }

    // ── #1 Create for a batch (Program Coordinator / trainer) ──────────

    static String forBatch(String body, String batchId) {
        return body.replace("\"sessionId\"", "\"batchId\": \"" + batchId + "\", \"sessionId\"");
    }

    static String pc() throws Exception {
        return token("pc1", List.of("PROGRAM_COORDINATOR"));
    }

    static String trainer(String id) throws Exception {
        return token(id, List.of("BP_PROGRAM_TRAINER"));
    }

    @Test
    void programCoordinatorCreatesForEveryBatchOfTheProgram() throws Exception {
        JsonNode r = post(pc(), forBatch(VALID, "b2"), 200);
        assertEquals("b2", r.at("/result/batchId").asText());
        assertEquals("b2", savedGroups.get(0).batchId());
        assertEquals("pc1", savedGroups.get(0).createdBy());
        assertEquals("b2", indexed.get(0).batchId());
        // another's batch (here an NLT's) too: batchSettings don't apply to PCs (it has no PROGRAM_COORDINATOR entry)
        r = post(pc(), forBatch(VALID, "b1"), 200);
        assertEquals("b1", r.at("/result/batchId").asText());
        assertEquals(2, savedGroups.size());
    }

    @Test
    void trainersCreateOnlyForTheBatchesTheirTypeAllows() throws Exception {
        post(trainer("nlt1"), forBatch(VALID, "b1"), 200); // MANAGE_OWN_BATCHES, created by nlt1
        assertError(post(trainer("nlt1"), forBatch(VALID, "b2"), 403), "RTS_FORBIDDEN"); // not theirs
        assertError(post(trainer("smt1"), forBatch(VALID, "b1"), 403), "RTS_FORBIDDEN"); // type not in batchSettings
        assertEquals(1, savedGroups.size());
    }

    @Test
    void batchCreateNeedsACoordinatorOfTheProgram() throws Exception {
        // a content creator (no coordinator role): refused without calling cb-ext
        JsonNode r = post(cc(), forBatch(VALID, "b1"), 403);
        assertError(r, "RTS_FORBIDDEN");
        assertEquals("Only a coordinator or trainer of this program can do this", r.at("/params/errmsg").asText());
        assertEquals(0, coordinatorCalls.get());
        // coordinator role, but not on this program
        assertError(post(token("pc9", List.of("PROGRAM_COORDINATOR")), forBatch(VALID, "b1"), 403), "RTS_FORBIDDEN");
        assertTrue(savedGroups.isEmpty());
        // an empty batchId is no batch: the content creator's create
        post(cc(), forBatch(VALID, ""), 200);
        assertNull(savedGroups.get(0).batchId());
    }

    @Test
    void batchCreateChecksTheBatchAndTheSession() throws Exception {
        JsonNode r = post(pc(), forBatch(VALID, "b404"), 404);
        assertError(r, "RTS_NOT_FOUND");
        assertEquals("Batch not found in this program", r.at("/params/errmsg").asText());
        r = post(pc(), forBatch(VALID, "b9"), 409);
        assertError(r, "RTS_BATCH_CLOSED");
        assertEquals("This batch has ended", r.at("/params/errmsg").asText());
        assertError(post(pc(), forBatch(VALID, "b2").replace("do_300", "do_399"), 404), "RTS_NOT_FOUND");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void aBatchAddsAtMostThreeInteractionsToASession() throws Exception {
        // do_301 is full for the content creator (3 sessionResources); a batch has its own limit
        String toFull = forBatch(VALID, "b2").replace("do_300", "do_301");
        for (int i = 0; i < 3; i++) {
            JsonNode r = post(pc(), toFull, 200);
            storeCreated(r);
        }
        JsonNode r = post(pc(), toFull, 409);
        assertError(r, "RTS_RESOURCE_LIMIT_REACHED");
        assertEquals("This batch already has 3 interactions in this session", r.at("/params/errmsg").asText());
        // other batches and other sessions are counted apart; a deleted one frees its place
        storeCreated(post(trainer("nlt1"), forBatch(VALID, "b1").replace("do_300", "do_301"), 200));
        post(pc(), forBatch(VALID, "b2"), 200);
        QuestionGroupRepositoryImpl.GroupRow first = savedGroups.get(0);
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction(first.programId(), first.sessionId(), first.groupId(),
                first.batchId(), first.title(), null, null, "DELETED", "pc1", T0, "pc1", T0), List.of());
        post(pc(), toFull, 200);
    }

    /** Puts a created interaction in the store (the fake's create only records it). */
    void storeCreated(JsonNode r) {
        QuestionGroupRepositoryImpl.GroupRow g = savedGroups.get(savedGroups.size() - 1);
        assertEquals(g.groupId(), r.at("/result/rtsQuestionGroupId").asText());
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction(g.programId(), g.sessionId(), g.groupId(), g.batchId(),
                g.title(), g.description(), null, g.status(), g.createdBy(), g.createdOn(), g.createdBy(),
                g.createdOn()), List.of());
    }

    @Test
    void cbExtDownIs503ForCoordinators() throws Exception {
        coordinatorError.set(RtsApiException.tryAgain());
        assertError(post(pc(), forBatch(VALID, "b1"), 503), "RTS_TRY_AGAIN");
        assertTrue(savedGroups.isEmpty());
        post(cc(), VALID, 200); // content creators don't need cb-ext
    }

    // ── not found / conflict ──────────

    @Test
    void unknownProgramIs404() throws Exception {
        programs.set(id -> Mono.error(RtsApiException.notFound("Program not found")));
        assertError(post(cc(), VALID, 404), "RTS_NOT_FOUND");
    }

    @Test
    void sessionMustBeAnOfflineSessionOfTheProgram() throws Exception {
        assertError(post(cc(), VALID.replace("do_300", "do_200"), 404), "RTS_NOT_FOUND");
        assertError(post(cc(), VALID.replace("do_300", "do_999"), 404), "RTS_NOT_FOUND");
    }

    @Test
    void fullSessionIs409() throws Exception {
        assertError(post(cc(), VALID.replace("do_300", "do_301"), 409), "RTS_RESOURCE_LIMIT_REACHED");
        assertTrue(savedGroups.isEmpty());
    }

    // ── malformed input (400 / 413 / 415) ──────────

    @Test
    void unknownFieldsAnywhereAre400() throws Exception {
        assertError(post(cc(), VALID.replace("{ \"request\"", "{ \"extra\": 1, \"request\""), 400), "RTS_INVALID_REQUEST");
        assertError(post(cc(), VALID.replace("\"type\": \"WORD_CLOUD\"", "\"questionId\": \"x\", \"type\": \"WORD_CLOUD\""), 400),
                "RTS_INVALID_REQUEST");
        assertError(post(cc(), VALID.replace("\"id\": \"o1\"", "\"id\": \"o1\", \"correct\": true"), 400), "RTS_INVALID_REQUEST");
    }

    @Test
    void platformEnvelopeFieldsAreAllowed() throws Exception {
        post(cc(), VALID.replace("{ \"request\"", "{ \"id\": \"api.rts.group.create\", \"ver\": \"v1\", \"params\": {}, \"request\""), 200);
    }

    @Test
    void malformedJsonIs400WithoutEcho() throws Exception {
        JsonNode r = post(cc(), "{ \"request\": { \"title\": \"<b>secret</b>\" ", 400);
        assertError(r, "RTS_INVALID_REQUEST");
        assertFalse(r.toString().contains("secret"));
        assertError(post(cc(), VALID + " {}", 400), "RTS_INVALID_REQUEST");
        assertError(post(cc(), "null", 400), "RTS_INVALID_REQUEST");
        assertError(post(cc(), "{}", 400), "RTS_INVALID_REQUEST");
    }

    @Test
    void wrongTypesAreNotCoerced() throws Exception {
        assertError(post(cc(), VALID.replace("\"maxChars\": 20", "\"maxChars\": \"20\""), 400), "RTS_INVALID_REQUEST");
        assertError(post(cc(), VALID.replace("\"questions\": [", "\"questions\": 5, \"x\": ["), 400), "RTS_INVALID_REQUEST");
    }

    @Test
    void fractionsAndDuplicateKeysAre400() throws Exception {
        assertError(post(cc(), VALID.replace("\"maxChars\": 20", "\"maxChars\": 19.5"), 400), "RTS_INVALID_REQUEST");
        assertError(post(cc(), VALID.replace("\"title\": \"Design Understanding\"",
                "\"title\": \"A\", \"title\": \"B\""), 400), "RTS_INVALID_REQUEST");
    }

    @Test
    void deepNestingIs400() throws Exception {
        String deep = "{\"request\":" + "[".repeat(50) + "]".repeat(50) + "}";
        assertError(post(cc(), deep, 400), "RTS_INVALID_REQUEST");
    }

    @Test
    void oversizedBodyIs413() throws Exception {
        String big = VALID.replace("Session check-in", "x".repeat(70_000));
        assertError(post(cc(), big, 413), "RTS_PAYLOAD_TOO_LARGE");
    }

    @Test
    void nonJsonContentTypeIs415() throws Exception {
        assertError(post(cc(), VALID, 415, MediaType.TEXT_PLAIN, null), "RTS_UNSUPPORTED_MEDIA_TYPE");
    }

    @Test
    void validationErrorNamesTheField() throws Exception {
        JsonNode r = post(cc(), VALID.replace("\"maxChars\": 20", "\"maxChars\": 21"), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("questions[1].maxChars"), r.toString());
    }

    @Test
    void injectionPayloadsAreStoredAsPlainText() throws Exception {
        String body = VALID.replace("Design Understanding", "<img src=x onerror=alert(1)>")
                .replace("Session check-in", "x'); DROP TABLE rts_question; --");
        post(cc(), body, 200);
        assertEquals("<img src=x onerror=alert(1)>", savedGroups.get(0).title());
        assertEquals("x'); DROP TABLE rts_question; --", savedGroups.get(0).description());
    }

    // ── limits and failures ──────────

    @Test
    void rateLimitIs429() throws Exception {
        redisCount.set(61L);
        assertError(post(cc(), VALID, 429), "RTS_TOO_MANY_REQUESTS");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void storeDownIs503() throws Exception {
        repo.createResult = Mono.error(RtsApiException.tryAgain());
        assertError(post(cc(), VALID, 503), "RTS_TRY_AGAIN");
        assertTrue(indexed.isEmpty(), "not indexed when the write failed");
        programs.set(id -> Mono.error(RtsApiException.tryAgain()));
        assertError(post(cc(), VALID, 503), "RTS_TRY_AGAIN");
    }

    @Test
    void unexpectedErrorsAreGeneric500() throws Exception {
        programs.set(id -> Mono.error(new IllegalStateException("cassandra-1.internal:9042 secret detail")));
        JsonNode r = post(cc(), VALID, 500);
        assertError(r, "RTS_SERVER_ERROR");
        assertFalse(r.toString().contains("secret"));
        assertFalse(r.toString().contains("internal"));
        assertEquals("SERVER_ERROR", r.at("/responseCode").asText());
    }

    // ── #2 Read ──────────

    static final String GROUP = "do_900";
    static final java.time.Instant T0 = java.time.Instant.parse("2026-12-02T10:00:00.123Z");

    void storeGroup(String status) {
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", GROUP, null,
                "Design Understanding",
                "Session check-in", null, status, "cc1", T0, "cc1", T0), List.of(
                new QuestionGroupRepositoryImpl.StoredQuestion(UUID.fromString("8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01"),
                        "SINGLE", "GRADED", "{\"text\":\"Which principle?\",\"questionImageUrl\":\"https://bucket.example/q1.png\","
                        + "\"options\":[{\"id\":\"o1\",\"text\":\"Integrity\",\"imageUrl\":\"https://bucket.example/o1.png\"},"
                        + "{\"id\":\"o2\",\"text\":\"Neutrality\"}],\"correctOptionIds\":[\"o1\"]}", null, "ACTIVE"),
                new QuestionGroupRepositoryImpl.StoredQuestion(UUID.fromString("8f0e1c2b-cb2e-11f0-9d1b-6b1f3c0a1e01"),
                        "TEXT", null, "{\"text\":\"Removed question\"}", 100, "DELETED"),
                new QuestionGroupRepositoryImpl.StoredQuestion(UUID.fromString("8f0e1c2c-cb2e-11f0-9d1b-6b1f3c0a1e01"),
                        "WORD_CLOUD", null, "{\"text\":\"One word\"}", 20, "ACTIVE")));
    }

    /**
     * #2 Read through POST /rts/v1/question-group/read: the ids of a readPath(program, group, session) are sent in the
     * body (the tests name an interaction by its path, as delete still does).
     */
    JsonNode get(String token, String path, int status) throws Exception {
        java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("/rts/v1/program/([^/]*)/question-group/([^?]*)(?:\\?sessionId=(.*))?").matcher(path);
        assertTrue(m.matches(), path);
        Map<String, Object> req = new java.util.LinkedHashMap<>();
        req.put("programId", m.group(1));
        req.put("rtsQuestionGroupId", m.group(2));
        if (m.group(3) != null) {
            req.put("sessionId", java.net.URLDecoder.decode(m.group(3), java.nio.charset.StandardCharsets.UTF_8));
        }
        return read(token, MAPPER.writeValueAsString(Map.of("request", req)), status);
    }

    JsonNode read(String token, String body, int status) throws Exception {
        WebTestClient.RequestBodySpec spec = client.post().uri("/rts/v1/question-group/read")
                .contentType(MediaType.APPLICATION_JSON);
        if (token != null) {
            spec.header("x-authenticated-user-token", token);
        }
        byte[] bytes = spec.bodyValue(body).exchange().expectStatus().isEqualTo(status)
                .expectBody().returnResult().getResponseBody();
        return MAPPER.readTree(bytes);
    }

    static String readPath(String program, String group, String session) {
        return "/rts/v1/program/" + program + "/question-group/" + group + (session == null ? "" : "?sessionId=" + session);
    }

    @Test
    void readIsAPostWithTheIdsInTheBody() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = read(cc(), """
                {"request": {"programId": "do_100", "sessionId": "do_300", "rtsQuestionGroupId": "do_900"}}""", 200);
        assertEquals(GROUP, r.at("/result/rtsQuestionGroupId").asText());
        assertEquals("api.rts.group.read", r.at("/id").asText());
        // the old GET is gone
        client.get().uri(readPath("do_100", GROUP, "do_300")).header("x-authenticated-user-token", cc())
                .exchange().expectStatus().isEqualTo(405);
        // strict body: the old field name and unknown fields are refused
        assertReadError(read(cc(), """
                {"request": {"programId": "do_100", "sessionId": "do_300", "groupId": "do_900"}}""", 400),
                "RTS_INVALID_REQUEST");
        assertReadError(read(cc(), "{}", 400), "RTS_INVALID_REQUEST");
    }

    static void assertReadError(JsonNode r, String code) {
        assertEquals("FAILED", r.at("/params/status").asText());
        assertEquals(code, r.at("/params/err").asText(), r.toString());
        assertEquals("api.rts.group.read", r.at("/id").asText());
    }

    @Test
    void readReturnsTheGroupWithActiveQuestionsInOrder() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = get(cc(), readPath("do_100", GROUP, "do_300"), 200);
        assertEquals("api.rts.group.read", r.at("/id").asText());
        JsonNode g = r.at("/result");
        assertEquals(GROUP, g.at("/rtsQuestionGroupId").asText());
        assertEquals("do_100", g.at("/programId").asText());
        assertEquals("do_300", g.at("/sessionId").asText());
        assertTrue(g.at("/batchId").isNull());
        assertEquals("Design Understanding", g.at("/title").asText());
        assertEquals("Session check-in", g.at("/description").asText());
        assertEquals("ACTIVE", g.at("/status").asText());
        assertEquals("cc1", g.at("/createdBy").asText());
        assertEquals("2026-12-02T10:00:00.123Z", g.at("/createdOn").asText());
        assertEquals("2026-12-02T10:00:00.123Z", g.at("/updatedOn").asText());
        assertFalse(g.at("/locked").asBoolean());
        assertEquals(2, g.at("/questionCount").asInt(), "the DELETED question is not returned");
        JsonNode q0 = g.at("/questions/0");
        assertEquals("8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01", q0.at("/questionId").asText());
        assertEquals("SINGLE", q0.at("/type").asText());
        assertEquals("GRADED", q0.at("/mode").asText());
        assertEquals("Which principle?", q0.at("/text").asText());
        assertEquals("https://bucket.example/q1.png", q0.at("/questionImageUrl").asText());
        assertEquals("https://bucket.example/o1.png", q0.at("/options/0/imageUrl").asText());
        assertTrue(q0.at("/options/1/imageUrl").isNull());
        assertEquals("o1", q0.at("/correctOptionIds/0").asText());
        JsonNode q1 = g.at("/questions/1");
        assertEquals("WORD_CLOUD", q1.at("/type").asText());
        assertEquals(20, q1.at("/maxChars").asInt());
        assertEquals(0, q1.at("/options").size());
        assertEquals(0, q1.at("/correctOptionIds").size());
    }

    @Test
    void readShowsLockedOnceLaunched() throws Exception {
        storeGroup("ACTIVE");
        repo.launched.add("do_100|do_300|" + GROUP);
        assertTrue(get(cc(), readPath("do_100", GROUP, "do_300"), 200).at("/result/locked").asBoolean());
    }

    @Test
    void readShowsLockedForALockedGroupLaunchedInAnotherSession() throws Exception {
        storeGroup("LOCKED"); // reused and launched elsewhere: no link row under this session
        assertTrue(get(cc(), readPath("do_100", GROUP, "do_300"), 200).at("/result/locked").asBoolean());
    }

    @Test
    void readNeedsAValidToken() throws Exception {
        storeGroup("ACTIVE");
        assertReadError(get(null, readPath("do_100", GROUP, "do_300"), 401), "RTS_UNAUTHORIZED");
        assertReadError(get("not-a-jwt", readPath("do_100", GROUP, "do_300"), 401), "RTS_UNAUTHORIZED");
    }

    @Test
    void readIsOnlyForContentCreatorsOfTheProgram() throws Exception {
        storeGroup("ACTIVE");
        assertReadError(get(token("cc9", List.of("CONTENT_CREATOR")), readPath("do_100", GROUP, "do_300"), 403),
                "RTS_FORBIDDEN");
        assertReadError(get(token("cc1", List.of("PUBLIC")), readPath("do_100", GROUP, "do_300"), 403),
                "RTS_FORBIDDEN");
    }

    @Test
    void readValidatesTheIds() throws Exception {
        JsonNode r = get(cc(), readPath("do_100", GROUP, null), 400);
        assertReadError(r, "RTS_INVALID_REQUEST");
        assertTrue(r.at("/params/errmsg").asText().contains("sessionId"), r.toString());
        assertReadError(get(cc(), readPath("do_100", "abc", "do_300"), 400), "RTS_INVALID_REQUEST");
        assertReadError(get(cc(), readPath("prog1", GROUP, "do_300"), 400), "RTS_INVALID_REQUEST");
        assertReadError(get(cc(), readPath("do_100", GROUP, "x'%20OR%201=1"), 400), "RTS_INVALID_REQUEST");
        assertEquals(0, programCalls.get(), "content-service is not called with ids that failed validation");
    }

    @Test
    void readOfABadStoredQuestionIs500WithASafeMessage() throws Exception {
        storeGroup("ACTIVE");
        repo.questions.put("do_100|" + GROUP, List.of(new QuestionGroupRepositoryImpl.StoredQuestion(
                UUID.fromString("8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01"), "TEXT", null, "{not json secret", 100,
                "ACTIVE")));
        JsonNode r = get(cc(), readPath("do_100", GROUP, "do_300"), 500);
        assertReadError(r, "RTS_SERVER_ERROR");
        assertEquals("Stored question data could not be read, please contact support", r.at("/params/errmsg").asText());
        assertFalse(r.toString().contains("secret"));
    }

    @Test
    void readUsesTheConfiguredTimestampFormat() throws Exception {
        client = client(TestSettings.withTimestampFormat("dd-MM-yyyy HH:mm:ss"));
        storeGroup("ACTIVE");
        JsonNode g = get(cc(), readPath("do_100", GROUP, "do_300"), 200).at("/result");
        assertEquals("02-12-2026 10:00:00", g.at("/createdOn").asText());
        assertEquals("02-12-2026 10:00:00", g.at("/updatedOn").asText());
    }

    @Test
    void unknownGroupOrWrongSessionIs404() throws Exception {
        storeGroup("ACTIVE");
        assertReadError(get(cc(), readPath("do_100", "do_901", "do_300"), 404), "RTS_NOT_FOUND");
        assertReadError(get(cc(), readPath("do_100", GROUP, "do_301"), 404), "RTS_NOT_FOUND");
        programs.set(id -> Mono.error(RtsApiException.notFound("Program not found")));
        assertReadError(get(cc(), readPath("do_100", GROUP, "do_300"), 404), "RTS_NOT_FOUND");
    }

    // ── #2 Read of an interaction used from elsewhere ("Use existing") ──────────

    /** do_950 lives in program do_777, session do_778 (not do_100's). */
    void storeOtherProgramGroup() {
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_777", "do_778", "do_950", null, "From P1", null,
                null,
                "ACTIVE", "cc7", T0, "cc7", T0), List.of());
    }

    /** do_100's session do_301 links do_950 with these extra entry fields (JSON object members). */
    void linkInProgram(String extra) throws Exception {
        ProgramView view = ProgramView.of(MAPPER.readTree(PROGRAM_JSON.replace(
                "\"identifier\": \"do_301\", \"primaryCategory\": \"Offline Session\", \"sessionResources\": [ {}, {}, {} ]",
                "\"identifier\": \"do_301\", \"primaryCategory\": \"Offline Session\", \"sessionResources\": "
                        + "[ {\"type\":\"LiveInteraction\",\"identifier\":\"do_950\"" + extra + "} ]")), MAPPER);
        programs.set(id -> Mono.just(view));
    }

    String readBody(String programId, String sessionId, String batchId, String groupId) throws Exception {
        Map<String, Object> req = new java.util.LinkedHashMap<>();
        req.put("programId", programId);
        req.put("sessionId", sessionId);
        if (batchId != null) {
            req.put("batchId", batchId);
        }
        req.put("rtsQuestionGroupId", groupId);
        return MAPPER.writeValueAsString(Map.of("request", req));
    }

    @Test
    void aLinkedInteractionOfAnotherProgramIsReadWithTheIdsWhereItIsUsed() throws Exception {
        storeOtherProgramGroup();
        linkInProgram(",\"sourceProgramId\":\"do_777\",\"sourceSessionId\":\"do_778\"");
        programCalls.set(0);
        JsonNode cc = read(cc(), readBody("do_100", "do_301", null, "do_950"), 200).at("/result");
        assertEquals(1, programCalls.get(), "the program is read once: the link is found in the program already read");
        assertEquals("From P1", cc.at("/title").asText());
        assertEquals("do_777", cc.at("/programId").asText(), "the interaction's own program");
        assertEquals("do_778", cc.at("/sessionId").asText());
        assertEquals("From P1", read(pc(), readBody("do_100", "do_301", null, "do_950"), 200).at("/result/title")
                .asText(), "a coordinator of the program that uses it");
    }

    @Test
    void aBatchLinkIsReadWithTheBatchIdAndTheLibraryIndex() throws Exception {
        storeOtherProgramGroup();
        ((FakeBatchRepository) batchRepository).attributes.put("do_100|b1",
                "{\"sessionDetails_v2\":[{\"sessionId\":\"do_301\",\"resources\":[{\"rtsQuestionGroupId\":\"do_950\"}]}]}");
        locations.put("do_950", new QuestionGroupLocator.Location("do_777", "do_778"));
        read(pc(), readBody("do_100", "do_301", null, "do_950"), 404);
        assertEquals("From P1", read(pc(), readBody("do_100", "do_301", "b1", "do_950"), 200).at("/result/title")
                .asText());
    }

    @Test
    void withABatchIdReadAddsThatBatchsRunForTheLobby() throws Exception {
        storeOtherProgramGroup();
        String links = "{\"sessionDetails_v2\":[{\"sessionId\":\"do_301\",\"resources\":[{\"rtsQuestionGroupId\":"
                + "\"do_950\"}]}]}";
        ((FakeBatchRepository) batchRepository).attributes.put("do_100|b1", links);
        ((FakeBatchRepository) batchRepository).attributes.put("do_100|b2", links);
        ((FakeBatchRepository) batchRepository).attributes.put("do_100|b3", links);
        locations.put("do_950", new QuestionGroupLocator.Location("do_777", "do_778"));
        Instant launched = Instant.parse("2026-12-11T11:22:28.538Z");
        Instant ended = Instant.parse("2026-12-11T11:25:40.627Z");
        // keyed by where it runs (do_100 / do_301), not where the interaction lives (do_777 / do_778)
        launches.rows.put(FakeRtsSessions.key("do_100", "do_301", "b1", "do_950"), new RtsSessionRecord("do_100", "do_301",
                "b1",
                "do_950", "do_777", "do_778", "482913", "ENDED", "pc1", launched, ended, "ENDED_BY_COORDINATOR"));
        launches.rows.put(FakeRtsSessions.key("do_100", "do_301", "b3", "do_950"), new RtsSessionRecord("do_100", "do_301",
                "b3",
                "do_950", "do_777", "do_778", "482914", "LIVE", "pc1", launched, null, null));

        JsonNode endedRun = read(pc(), readBody("do_100", "do_301", "b1", "do_950"), 200).at("/result");
        assertEquals("From P1", endedRun.at("/title").asText());
        assertEquals("ENDED", endedRun.at("/liveStatus").asText());
        assertEquals("2026-12-11T11:22:28.538Z", endedRun.at("/launchedOn").asText());
        assertEquals("2026-12-11T11:25:40.627Z", endedRun.at("/endedOn").asText());
        assertEquals("ENDED_BY_COORDINATOR", endedRun.at("/endReason").asText());
        assertTrue(endedRun.at("/rtsCode").isMissingNode(), "the join code is not read out here");

        JsonNode live = read(pc(), readBody("do_100", "do_301", "b3", "do_950"), 200).at("/result");
        assertEquals("LIVE", live.at("/liveStatus").asText());
        assertTrue(live.at("/endedOn").isNull());
        assertTrue(live.at("/endReason").isNull());

        JsonNode notStarted = read(pc(), readBody("do_100", "do_301", "b2", "do_950"), 200).at("/result");
        assertEquals("NOT_STARTED", notStarted.at("/liveStatus").asText(), "same interaction, another batch");
        assertTrue(notStarted.at("/launchedOn").isNull());
        assertTrue(notStarted.at("/endedOn").isNull());
        assertTrue(notStarted.at("/endReason").isNull());
    }

    @Test
    void withoutABatchIdReadHasNoRunFields() throws Exception {
        storeOtherProgramGroup();
        linkInProgram(",\"sourceProgramId\":\"do_777\",\"sourceSessionId\":\"do_778\"");
        JsonNode g = read(cc(), readBody("do_100", "do_301", null, "do_950"), 200).at("/result");
        assertTrue(g.at("/liveStatus").isMissingNode());
        assertTrue(g.at("/launchedOn").isMissingNode());
        assertTrue(g.at("/endedOn").isMissingNode());
        assertTrue(g.at("/endReason").isMissingNode());
        String emptyBatch = "{\"request\":{\"programId\":\"do_100\",\"sessionId\":\"do_301\",\"batchId\":\"\","
                + "\"rtsQuestionGroupId\":\"do_950\"}}";
        assertTrue(read(cc(), emptyBatch, 200).at("/result/liveStatus").isMissingNode(), "\"\" is no batch");
    }

    @Test
    void anInteractionOfAnotherProgramIsNotReadWithoutALinkOrByOutsiders() throws Exception {
        storeOtherProgramGroup();
        locations.put("do_950", new QuestionGroupLocator.Location("do_777", "do_778"));
        assertReadError(read(cc(), readBody("do_100", "do_301", null, "do_950"), 404), "RTS_NOT_FOUND");
        linkInProgram(",\"sourceProgramId\":\"do_777\",\"sourceSessionId\":\"do_778\"");
        assertReadError(read(cc(), readBody("do_100", "do_300", null, "do_950"), 404), "RTS_NOT_FOUND");
        assertReadError(read(token("x9", List.of("PROGRAM_COORDINATOR")), readBody("do_100", "do_301", null,
                "do_950"), 403), "RTS_FORBIDDEN");
    }

    @Test
    void readRejectsABadBatchId() throws Exception {
        assertReadError(read(cc(), readBody("do_100", "do_300", "b 1;", GROUP), 400), "RTS_INVALID_REQUEST");
    }

    @Test
    void deletedGroupIs409() throws Exception {
        storeGroup("DELETED");
        assertReadError(get(cc(), readPath("do_100", GROUP, "do_300"), 409), "RTS_GROUP_DELETED");
    }

    @Test
    void readStoreDownIs503() throws Exception {
        storeGroup("ACTIVE");
        repo.readError = RtsApiException.tryAgain();
        assertReadError(get(cc(), readPath("do_100", GROUP, "do_300"), 503), "RTS_TRY_AGAIN");
    }

    @Test
    void readIsNotRateLimited() throws Exception {
        storeGroup("ACTIVE");
        redisCount.set(1000L);
        get(cc(), readPath("do_100", GROUP, "do_300"), 200);
    }

    // ── #3 Update ──────────

    static final String UPDATE = """
            { "request": { "sessionId": "do_300", "updatedOn": "2026-12-02T10:00:00.123Z",
              "title": "Design Understanding v2",
              "questions": [
                { "type": "MULTI", "mode": "GRADED", "text": "Which apply?",
                  "options": [ { "id": "a", "text": "A" }, { "id": "b", "text": "B" }, { "id": "c", "text": "C" } ],
                  "correctOptionIds": ["a", "c"] },
                { "type": "TEXT", "text": "What will you apply at work?" },
                { "type": "SINGLE", "mode": "POLL", "text": "Field visit?",
                  "questionImageUrl": "https://bucket.example/rts/visit.png",
                  "options": [ { "id": "y", "text": "Yes" }, { "id": "n", "text": "No" } ] } ] } }
            """;

    JsonNode put(String token, String path, String body, int status) throws Exception {
        WebTestClient.RequestBodySpec spec = client.put().uri(path).contentType(MediaType.APPLICATION_JSON);
        if (token != null) {
            spec.header("x-authenticated-user-token", token);
        }
        byte[] bytes = spec.bodyValue(body).exchange().expectStatus().isEqualTo(status)
                .expectBody().returnResult().getResponseBody();
        return MAPPER.readTree(bytes);
    }

    JsonNode delete(String token, String path, int status) throws Exception {
        WebTestClient.RequestHeadersSpec<?> spec = client.delete().uri(path);
        if (token != null) {
            spec = spec.header("x-authenticated-user-token", token);
        }
        byte[] bytes = spec.exchange().expectStatus().isEqualTo(status).expectBody().returnResult().getResponseBody();
        return MAPPER.readTree(bytes);
    }

    static String groupPath(String program, String group) {
        return "/rts/v1/program/" + program + "/question-group/" + group;
    }

    static void assertApiError(JsonNode r, String api, String code) {
        assertEquals("FAILED", r.at("/params/status").asText());
        assertEquals(code, r.at("/params/err").asText(), r.toString());
        assertEquals(api, r.at("/id").asText());
    }

    @Test
    void updateReplacesTheQuestionsAndReturnsTheNewOnes() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = put(cc(), groupPath("do_100", GROUP), UPDATE, 200);
        assertEquals("api.rts.group.update", r.at("/id").asText());
        assertEquals("SUCCESSFUL", r.at("/params/status").asText());
        JsonNode g = r.at("/result");
        assertEquals(GROUP, g.at("/rtsQuestionGroupId").asText());
        assertEquals("do_300", g.at("/sessionId").asText());
        assertEquals(3, g.at("/questionCount").asInt());
        assertEquals(List.of("MULTI", "TEXT", "SINGLE"), List.of(g.at("/questions/0/type").asText(),
                g.at("/questions/1/type").asText(), g.at("/questions/2/type").asText()));
        assertEquals(100, g.at("/questions/1/maxChars").asInt(), "default maxChars applied");
        assertEquals("https://bucket.example/rts/visit.png", g.at("/questions/2/questionImageUrl").asText());
        java.time.Instant updatedOn = java.time.Instant.parse(g.at("/updatedOn").asText());
        assertTrue(updatedOn.isAfter(T0));
        java.util.Set<String> oldIds = java.util.Set.of("8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01",
                "8f0e1c2c-cb2e-11f0-9d1b-6b1f3c0a1e01");
        g.at("/questions").forEach(q -> assertFalse(oldIds.contains(q.at("/questionId").asText()), "new ids"));

        // the ACTIVE questions were replaced (the already DELETED one is left alone), one write
        assertEquals(1, repo.updates.size());
        assertEquals(List.of(UUID.fromString("8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01"),
                UUID.fromString("8f0e1c2c-cb2e-11f0-9d1b-6b1f3c0a1e01")), repo.replaced.get(0));
        QuestionGroupRepositoryImpl.InteractionChange c = repo.updates.get(0);
        assertEquals("Design Understanding v2", c.title());
        assertNull(c.description(), "description not sent = cleared");
        assertEquals("cc1", c.updatedBy());
        assertEquals(updatedOn, c.updatedOn());

        // the library index gets the new title; created fields kept
        QuestionGroupIndexer.GroupDocument d = indexed.get(indexed.size() - 1);
        assertEquals("Design Understanding v2", d.title());
        assertEquals("ACTIVE", d.status());
        assertEquals(T0, d.createdOn());
        assertEquals(updatedOn, d.updatedOn());

        // read now returns the new questions in the order sent, with the new version
        JsonNode read = get(cc(), readPath("do_100", GROUP, "do_300"), 200).at("/result");
        assertEquals(3, read.at("/questionCount").asInt());
        assertEquals(g.at("/questions/0/questionId").asText(), read.at("/questions/0/questionId").asText());
        assertEquals(g.at("/updatedOn").asText(), read.at("/updatedOn").asText());
        assertTrue(read.at("/description").isNull());
    }

    @Test
    void secondUpdateWithTheOldVersionIs409Conflict() throws Exception {
        storeGroup("ACTIVE");
        put(cc(), groupPath("do_100", GROUP), UPDATE, 200);
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 409), "api.rts.group.update", "RTS_CONFLICT");
        assertEquals(1, repo.updates.size(), "nothing written for the stale save");
    }

    /** Another request saved the same interaction after this one read it (e.g. on another pod). */
    private void anotherSaveGetsThereFirst(String status) {
        repo.beforeWrite = () -> {
            String key = "do_100|do_300|" + GROUP;
            QuestionGroupRepositoryImpl.StoredInteraction g = repo.groups.get(key);
            repo.groups.put(key, new QuestionGroupRepositoryImpl.StoredInteraction(g.programId(), g.sessionId(),
                    g.groupId(),
                    g.batchId(), "Saved by the other request", g.description(), g.sourceGroupId(), status,
                    g.createdBy(), g.createdOn(), "cc2", T0.plusSeconds(1)));
        };
    }

    @Test
    void simultaneousUpdateThatLosesIs409ConflictAndWritesNothing() throws Exception {
        storeGroup("ACTIVE");
        List<QuestionGroupRepositoryImpl.StoredQuestion> before = repo.questions.get("do_100|" + GROUP);
        anotherSaveGetsThereFirst("ACTIVE");
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 409), "api.rts.group.update", "RTS_CONFLICT");
        assertEquals(before, repo.questions.get("do_100|" + GROUP), "no questions added or retired");
        assertEquals("Saved by the other request", repo.groups.get("do_100|do_300|" + GROUP).title());
        assertTrue(indexed.isEmpty(), "the losing save is not indexed");
    }

    @Test
    void updateThatLosesToASimultaneousDeleteIs409Deleted() throws Exception {
        storeGroup("ACTIVE");
        anotherSaveGetsThereFirst("DELETED");
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 409), "api.rts.group.update",
                "RTS_GROUP_DELETED");
        assertTrue(indexed.isEmpty());
    }

    @Test
    void readShowsOnlyTheQuestionsOfTheLatestSave() throws Exception {
        // left by an earlier race (before this guard): two sets ACTIVE, only one of the group's version
        java.time.Instant v2 = T0.plusSeconds(5);
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", GROUP, null, "T", null, null,
                "ACTIVE", "cc1", T0, "cc1", v2), List.of(
                new QuestionGroupRepositoryImpl.StoredQuestion(UUID.fromString("8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01"),
                        "TEXT", null, "{\"text\":\"Lost save\"}", 100, "ACTIVE", T0.plusSeconds(4)),
                new QuestionGroupRepositoryImpl.StoredQuestion(UUID.fromString("8f0e1c2c-cb2e-11f0-9d1b-6b1f3c0a1e01"),
                        "TEXT", null, "{\"text\":\"Winning save\"}", 100, "ACTIVE", v2)));
        JsonNode g = get(cc(), readPath("do_100", GROUP, "do_300"), 200).at("/result");
        assertEquals(1, g.at("/questionCount").asInt(), g.toString());
        assertEquals("Winning save", g.at("/questions/0/text").asText());
    }

    @Test
    void updateWithTheNewVersionWorks() throws Exception {
        storeGroup("ACTIVE");
        String v2 = put(cc(), groupPath("do_100", GROUP), UPDATE, 200).at("/result/updatedOn").asText();
        put(cc(), groupPath("do_100", GROUP), UPDATE.replace("2026-12-02T10:00:00.123Z", v2), 200);
        assertEquals(2, repo.updates.size());
    }

    @Test
    void updateNeedsUpdatedOnAndSessionId() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = put(cc(), groupPath("do_100", GROUP), UPDATE.replace("\"updatedOn\": \"2026-12-02T10:00:00.123Z\",", ""), 400);
        assertApiError(r, "api.rts.group.update", "RTS_INVALID_REQUEST");
        assertTrue(r.at("/params/errmsg").asText().contains("updatedOn"), r.toString());
        r = put(cc(), groupPath("do_100", GROUP), UPDATE.replace("2026-12-02T10:00:00.123Z", "yesterday"), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("updatedOn"), r.toString());
        r = put(cc(), groupPath("do_100", GROUP), UPDATE.replace("\"sessionId\": \"do_300\",", ""), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("sessionId"), r.toString());
        assertApiError(put(cc(), groupPath("prog1", GROUP), UPDATE, 400), "api.rts.group.update", "RTS_INVALID_REQUEST");
        assertTrue(repo.updates.isEmpty());
    }

    @Test
    void updateUsesTheCreateQuestionRules() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = put(cc(), groupPath("do_100", GROUP), UPDATE.replace("\"correctOptionIds\": [\"a\", \"c\"]",
                "\"correctOptionIds\": [\"z\"]"), 400);
        assertTrue(r.at("/params/errmsg").asText().startsWith("questions[0].correctOptionIds"), r.toString());
        r = put(cc(), groupPath("do_100", GROUP), UPDATE.replace("https://bucket.example/rts/visit.png",
                "https://evil.example/x.png"), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("questionImageUrl"), r.toString());
        assertApiError(put(cc(), groupPath("do_100", GROUP),
                "{ \"request\": { \"sessionId\": \"do_300\", \"updatedOn\": \"2026-12-02T10:00:00.123Z\", "
                        + "\"title\": \"T\", \"questions\": [] } }", 400), "api.rts.group.update", "RTS_INVALID_REQUEST");
        assertTrue(repo.updates.isEmpty());
    }

    @Test
    void updateRefusesServerOwnedFields() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = put(cc(), groupPath("do_100", GROUP), UPDATE.replace("\"title\":", "\"createdBy\": \"cc9\", \"title\":"), 400);
        assertEquals("Unknown field: createdBy", r.at("/params/errmsg").asText());
        r = put(cc(), groupPath("do_100", GROUP), UPDATE.replace("{ \"type\": \"TEXT\"",
                "{ \"questionId\": \"8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01\", \"type\": \"TEXT\""), 400);
        assertEquals("Unknown field: questionId", r.at("/params/errmsg").asText());
    }

    // ── #3a PATCH (partial update) ──────────

    static final String Q1 = "8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01";
    static final String Q3 = "8f0e1c2c-cb2e-11f0-9d1b-6b1f3c0a1e01";
    static final String V0 = "2026-12-02T10:00:00.123Z";

    /** Fix the correct answer of Q1 (o1 -> o2): same content otherwise. */
    static final String FIX_Q1 = """
            { "questionId": "%s", "type": "SINGLE", "mode": "GRADED", "text": "Which principle?",
              "options": [ { "id": "o1", "text": "Integrity" }, { "id": "o2", "text": "Neutrality" } ],
              "correctOptionIds": ["o2"] }""".formatted(Q1);

    static String patchBody(String fields) {
        return "{ \"request\": { \"sessionId\": \"do_300\", \"updatedOn\": \"" + V0 + "\"" + fields + " } }";
    }

    JsonNode patch(String token, String path, String body, int status) throws Exception {
        WebTestClient.RequestBodySpec spec = client.patch().uri(path).contentType(MediaType.APPLICATION_JSON);
        if (token != null) {
            spec.header("x-authenticated-user-token", token);
        }
        byte[] bytes = spec.bodyValue(body).exchange().expectStatus().isEqualTo(status)
                .expectBody().returnResult().getResponseBody();
        return MAPPER.readTree(bytes);
    }

    static List<String> questionIds(JsonNode g) {
        List<String> ids = new java.util.ArrayList<>();
        g.at("/questions").forEach(q -> ids.add(q.at("/questionId").asText()));
        return ids;
    }

    @Test
    void patchEditKeepsTheQuestionIdAndPosition() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = patch(cc(), groupPath("do_100", GROUP), patchBody(", \"updateQuestions\": [" + FIX_Q1 + "]"), 200);
        assertEquals("api.rts.group.patch", r.at("/id").asText());
        JsonNode g = r.at("/result");
        assertEquals(List.of(Q1, Q3), questionIds(g), "same ids, same order");
        assertEquals("o2", g.at("/questions/0/correctOptionIds/0").asText(), "the fix");
        assertEquals("One word", g.at("/questions/1/text").asText(), "untouched question as stored");
        assertEquals(0, g.at("/addedQuestionIds").size());
        // title and description not sent: unchanged
        assertEquals("Design Understanding", repo.updates.get(0).title());
        assertEquals("Session check-in", repo.updates.get(0).description());
        // read gives the same ids, the fix, and the new version
        JsonNode read = get(cc(), readPath("do_100", GROUP, "do_300"), 200).at("/result");
        assertEquals(List.of(Q1, Q3), questionIds(read));
        assertEquals("o2", read.at("/questions/0/correctOptionIds/0").asText());
        assertEquals(g.at("/updatedOn").asText(), read.at("/updatedOn").asText());
    }

    @Test
    void patchAddsAtTheEndAndRemoves() throws Exception {
        storeGroup("ACTIVE");
        JsonNode g = patch(cc(), groupPath("do_100", GROUP), patchBody(", \"removeQuestionIds\": [\"" + Q1 + "\"],"
                + " \"addQuestions\": [ { \"type\": \"TEXT\", \"text\": \"Anything else?\" } ]"), 200)
                .at("/result");
        String added = g.at("/addedQuestionIds/0").asText();
        assertEquals(List.of(Q3, added), questionIds(g));
        assertEquals(2, g.at("/questionCount").asInt());
        JsonNode read = get(cc(), readPath("do_100", GROUP, "do_300"), 200).at("/result");
        assertEquals(List.of(Q3, added), questionIds(read), "removed one gone, new one last");
    }

    @Test
    void patchTitleOnlyLeavesTheQuestionsAndEmptyDescriptionClearsIt() throws Exception {
        storeGroup("ACTIVE");
        JsonNode g = patch(cc(), groupPath("do_100", GROUP),
                patchBody(", \"title\": \"Renamed\", \"description\": \"\""), 200).at("/result");
        assertEquals(List.of(Q1, Q3), questionIds(g));
        assertEquals("Renamed", repo.updates.get(0).title());
        assertNull(repo.updates.get(0).description());
        assertTrue(repo.patchedEdited.get(0).isEmpty());
        JsonNode read = get(cc(), readPath("do_100", GROUP, "do_300"), 200).at("/result");
        assertEquals("Renamed", read.at("/title").asText());
        assertEquals(List.of(Q1, Q3), questionIds(read), "kept questions stay current after the new version");
    }

    @Test
    void patchRejectsBadRequests() throws Exception {
        storeGroup("ACTIVE");
        String path = groupPath("do_100", GROUP);
        JsonNode r = patch(cc(), path, patchBody(""), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("nothing to change"), r.toString());
        r = patch(cc(), path, patchBody(", \"removeQuestionIds\": [\"8f0e1c2b-cb2e-11f0-9d1b-6b1f3c0a1e01\"]"), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("is not a question of this interaction"),
                "an already removed question");
        r = patch(cc(), path, patchBody(", \"removeQuestionIds\": [\"not-a-uuid\"]"), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("removeQuestionIds[0]: must be a questionId"), r.toString());
        r = patch(cc(), path, patchBody(", \"updateQuestions\": [" + FIX_Q1 + "], \"removeQuestionIds\": [\"" + Q1
                + "\"]"), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("given more than once"), r.toString());
        r = patch(cc(), path, patchBody(", \"removeQuestionIds\": [\"" + Q1 + "\", \"" + Q3 + "\"]"), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("must remain (would be 0)"), r.toString());
        r = patch(cc(), path, patchBody(", \"title\": \"  \""), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("title: is required"), r.toString());
        r = patch(cc(), path, patchBody(", \"questions\": []"), 400);
        assertEquals("Unknown field: questions", r.at("/params/errmsg").asText());
        r = patch(cc(), path, patchBody(", \"updateQuestions\": [" + FIX_Q1.replace("\"o2\"]", "\"o9\"]") + "]"),
                400);
        assertTrue(r.at("/params/errmsg").asText().contains("updateQuestions[0]"), "same rules as create");
        assertTrue(repo.updates.isEmpty(), "nothing written");
    }

    @Test
    void patchFollowsTheSameStateRulesAsUpdate() throws Exception {
        storeGroup("ACTIVE");
        String path = groupPath("do_100", GROUP);
        String body = patchBody(", \"title\": \"X\"");
        patch(cc(), path, body, 200);
        assertApiError(patch(cc(), path, body, 409), "api.rts.group.patch", "RTS_CONFLICT"); // old version
        assertApiError(patch(token("cc9", List.of("CONTENT_CREATOR")), path, body, 403), "api.rts.group.patch",
                "RTS_FORBIDDEN");
        repo.launched.add("do_100|do_300|" + GROUP);
        storeGroup("ACTIVE");
        assertApiError(patch(cc(), path, body, 409), "api.rts.group.patch", "RTS_GROUP_LOCKED");
        storeGroup("DELETED");
        assertApiError(patch(cc(), path, body, 409), "api.rts.group.patch", "RTS_GROUP_DELETED");
    }

    @Test
    void simultaneousPatchesOfOneVersionOnlyOneWins() throws Exception {
        storeGroup("ACTIVE");
        // another save of the same version gets to the store first
        repo.beforeWrite = () -> repo.groups.computeIfPresent("do_100|do_300|" + GROUP,
                (k, g) -> new QuestionGroupRepositoryImpl.StoredInteraction(g.programId(), g.sessionId(), g.groupId(),
                        g.batchId(), "Other", g.description(), g.sourceGroupId(), g.status(), g.createdBy(),
                        g.createdOn(), "cc2", T0.plusSeconds(1)));
        assertApiError(patch(cc(), groupPath("do_100", GROUP), patchBody(", \"title\": \"Mine\""), 409),
                "api.rts.group.patch", "RTS_CONFLICT");
    }

    @Test
    void updateOfALaunchedGroupIs409Locked() throws Exception {
        storeGroup("ACTIVE");
        repo.launched.add("do_100|do_300|" + GROUP);
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 409), "api.rts.group.update", "RTS_GROUP_LOCKED");
        assertTrue(repo.updates.isEmpty());
    }

    @Test
    void updateOfADeletedGroupIs409() throws Exception {
        storeGroup("DELETED");
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 409), "api.rts.group.update", "RTS_GROUP_DELETED");
    }

    @Test
    void updateIsOnlyForContentCreatorsOfTheProgram() throws Exception {
        storeGroup("ACTIVE");
        assertApiError(put(token("cc9", List.of("CONTENT_CREATOR")), groupPath("do_100", GROUP), UPDATE, 403),
                "api.rts.group.update", "RTS_FORBIDDEN");
        assertApiError(put(token("cc1", List.of("PUBLIC")), groupPath("do_100", GROUP), UPDATE, 403),
                "api.rts.group.update", "RTS_FORBIDDEN");
        assertApiError(put(null, groupPath("do_100", GROUP), UPDATE, 401), "api.rts.group.update", "RTS_UNAUTHORIZED");
        assertTrue(repo.updates.isEmpty());
    }

    @Test
    void updateOfAnUnknownGroupOrWrongSessionIs404() throws Exception {
        storeGroup("ACTIVE");
        assertApiError(put(cc(), groupPath("do_100", "do_901"), UPDATE, 404), "api.rts.group.update", "RTS_NOT_FOUND");
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE.replace("do_300", "do_301"), 404),
                "api.rts.group.update", "RTS_NOT_FOUND");
    }

    @Test
    void updateIsRateLimitedAndNeedsJson() throws Exception {
        storeGroup("ACTIVE");
        WebTestClient.RequestBodySpec spec = client.put().uri(groupPath("do_100", GROUP))
                .contentType(MediaType.TEXT_PLAIN).header("x-authenticated-user-token", cc());
        spec.bodyValue(UPDATE).exchange().expectStatus().isEqualTo(415);
        redisCount.set(1000L);
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 429), "api.rts.group.update", "RTS_TOO_MANY_REQUESTS");
        assertTrue(repo.updates.isEmpty());
    }

    @Test
    void updateStoreDownIs503AndNothingIsIndexed() throws Exception {
        storeGroup("ACTIVE");
        repo.writeResult = Mono.error(RtsApiException.tryAgain());
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 503), "api.rts.group.update", "RTS_TRY_AGAIN");
        assertTrue(indexed.isEmpty());
        assertEquals(T0, repo.groups.get("do_100|do_300|" + GROUP).updatedOn(), "old version kept");
    }

    // ── #4 Delete ──────────

    @Test
    void deleteMarksTheGroupDeleted() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = delete(cc(), readPath("do_100", GROUP, "do_300"), 200);
        assertEquals("api.rts.group.delete", r.at("/id").asText());
        assertEquals(GROUP, r.at("/result/rtsQuestionGroupId").asText());
        assertEquals("DELETED", r.at("/result/status").asText());
        assertEquals(List.of("do_100|do_300|" + GROUP), repo.deletes);
        QuestionGroupIndexer.GroupDocument d = indexed.get(indexed.size() - 1);
        assertEquals("DELETED", d.status());
        assertEquals("Design Understanding", d.title());
        assertTrue(d.updatedOn().isAfter(T0));
        assertReadError(get(cc(), readPath("do_100", GROUP, "do_300"), 409), "RTS_GROUP_DELETED");
    }

    @Test
    void deletingAgainReturnsTheSameResultWithoutWriting() throws Exception {
        storeGroup("ACTIVE");
        delete(cc(), readPath("do_100", GROUP, "do_300"), 200);
        JsonNode r = delete(cc(), readPath("do_100", GROUP, "do_300"), 200);
        assertEquals("DELETED", r.at("/result/status").asText());
        assertEquals(1, repo.deletes.size());
    }

    @Test
    void simultaneousDeleteThatLosesStillReturnsDeletedWithoutIndexing() throws Exception {
        storeGroup("ACTIVE");
        anotherSaveGetsThereFirst("DELETED");
        JsonNode r = delete(cc(), readPath("do_100", GROUP, "do_300"), 200);
        assertEquals("DELETED", r.at("/result/status").asText());
        assertEquals("cc2", repo.groups.get("do_100|do_300|" + GROUP).updatedBy(), "the first delete is kept");
        assertTrue(indexed.isEmpty(), "indexed once, by the request that deleted it");
    }

    @Test
    void updateAndDeleteOfALockedGroupAre409Locked() throws Exception {
        storeGroup("LOCKED");
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 409), "api.rts.group.update", "RTS_GROUP_LOCKED");
        assertApiError(delete(cc(), readPath("do_100", GROUP, "do_300"), 409), "api.rts.group.delete",
                "RTS_GROUP_LOCKED");
        assertTrue(repo.updates.isEmpty());
        assertTrue(repo.deletes.isEmpty());
        assertEquals("LOCKED", repo.groups.get("do_100|do_300|" + GROUP).status());
    }

    @Test
    void updateThatLosesToASimultaneousLaunchIs409Locked() throws Exception {
        storeGroup("ACTIVE");
        anotherSaveGetsThereFirst("LOCKED");
        assertApiError(put(cc(), groupPath("do_100", GROUP), UPDATE, 409), "api.rts.group.update", "RTS_GROUP_LOCKED");
        assertTrue(indexed.isEmpty());
    }

    @Test
    void deleteThatLosesToASimultaneousLaunchIs409Locked() throws Exception {
        storeGroup("ACTIVE");
        anotherSaveGetsThereFirst("LOCKED");
        assertApiError(delete(cc(), readPath("do_100", GROUP, "do_300"), 409), "api.rts.group.delete",
                "RTS_GROUP_LOCKED");
        assertEquals("LOCKED", repo.groups.get("do_100|do_300|" + GROUP).status());
        assertTrue(indexed.isEmpty());
    }

    @Test
    void deleteOfALaunchedGroupIs409Locked() throws Exception {
        storeGroup("ACTIVE");
        repo.launched.add("do_100|do_300|" + GROUP);
        assertApiError(delete(cc(), readPath("do_100", GROUP, "do_300"), 409), "api.rts.group.delete", "RTS_GROUP_LOCKED");
        assertTrue(repo.deletes.isEmpty());
    }

    @Test
    void deleteChecksIdsAccessAndExistence() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = delete(cc(), readPath("do_100", GROUP, null), 400);
        assertApiError(r, "api.rts.group.delete", "RTS_INVALID_REQUEST");
        assertTrue(r.at("/params/errmsg").asText().contains("sessionId"), r.toString());
        assertApiError(delete(null, readPath("do_100", GROUP, "do_300"), 401), "api.rts.group.delete", "RTS_UNAUTHORIZED");
        assertApiError(delete(token("cc9", List.of("CONTENT_CREATOR")), readPath("do_100", GROUP, "do_300"), 403),
                "api.rts.group.delete", "RTS_FORBIDDEN");
        assertApiError(delete(cc(), readPath("do_100", "do_901", "do_300"), 404), "api.rts.group.delete", "RTS_NOT_FOUND");
        assertTrue(repo.deletes.isEmpty());
    }

    @Test
    void deleteIsRateLimitedAndStoreDownIs503() throws Exception {
        storeGroup("ACTIVE");
        repo.writeResult = Mono.error(RtsApiException.tryAgain());
        assertApiError(delete(cc(), readPath("do_100", GROUP, "do_300"), 503), "api.rts.group.delete", "RTS_TRY_AGAIN");
        assertTrue(indexed.isEmpty());
        assertEquals("ACTIVE", repo.groups.get("do_100|do_300|" + GROUP).status());
        redisCount.set(1000L);
        assertApiError(delete(cc(), readPath("do_100", GROUP, "do_300"), 429), "api.rts.group.delete",
                "RTS_TOO_MANY_REQUESTS");
    }

    // ── #2 / #3 / #4 for Program Coordinators and trainers ──────────

    /** A batch interaction of do_300 (same questions as storeGroup), created by the batch's manager. */
    void storeBatchGroup(String groupId, String batchId) {
        storeGroup("ACTIVE");
        QuestionGroupRepositoryImpl.StoredInteraction cc = repo.groups.get("do_100|do_300|" + GROUP);
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", groupId, batchId, cc.title(),
                cc.description(), null, "ACTIVE", "pc1", T0, "pc1", T0),
                repo.questions.get("do_100|" + GROUP));
    }

    @Test
    void coordinatorsAndTrainersMayReadTheContentCreatorsInteractions() throws Exception {
        storeGroup("ACTIVE");
        assertEquals(GROUP, get(pc(), readPath("do_100", GROUP, "do_300"), 200).at("/result/rtsQuestionGroupId").asText());
        get(trainer("nlt1"), readPath("do_100", GROUP, "do_300"), 200);
        get(trainer("smt1"), readPath("do_100", GROUP, "do_300"), 200); // read-only: any trainer of the program
        assertReadError(get(token("pc9", List.of("PROGRAM_COORDINATOR")), readPath("do_100", GROUP, "do_300"), 403),
                "RTS_FORBIDDEN");
    }

    @Test
    void coordinatorsCannotChangeTheContentCreatorsInteractions() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = put(pc(), groupPath("do_100", GROUP), UPDATE, 403);
        assertApiError(r, "api.rts.group.update", "RTS_FORBIDDEN");
        assertEquals("Only a content creator of this program can do this", r.at("/params/errmsg").asText());
        assertApiError(delete(trainer("nlt1"), readPath("do_100", GROUP, "do_300"), 403), "api.rts.group.delete",
                "RTS_FORBIDDEN");
        assertTrue(repo.updates.isEmpty());
        assertTrue(repo.deletes.isEmpty());
    }

    // ── #1 / #2 / #3 / #4 / #5 / #6: coordinators' and trainers' own program-level interactions ──────────

    /** A program-level interaction of do_300 (no batchId, same questions as storeGroup) created by a coordinator. */
    void storeProgramItem(String groupId, String createdBy) {
        storeGroup("ACTIVE");
        QuestionGroupRepositoryImpl.StoredInteraction cc = repo.groups.get("do_100|do_300|" + GROUP);
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", groupId, null, cc.title(),
                cc.description(), null, "ACTIVE", createdBy, T0, createdBy, T0),
                repo.questions.get("do_100|" + GROUP));
    }

    @Test
    void coordinatorsAndTrainersCreateWithoutABatchInAnySession() throws Exception {
        JsonNode r = post(pc(), VALID, 200);
        assertTrue(r.at("/result/batchId").isNull(), r.toString());
        assertNull(savedGroups.get(0).batchId());
        assertEquals("pc1", savedGroups.get(0).createdBy());
        assertNull(indexed.get(0).batchId());
        post(trainer("smt1"), VALID, 200); // any trainer of the program
        assertEquals("smt1", savedGroups.get(1).createdBy());
        // any offline session of the program, without the Content Creator's per-session limit (do_301 is full for them)
        post(pc(), VALID.replace("do_300", "do_301"), 200);
        // not a coordinator of this program; no coordinator role at all
        assertError(post(token("pc9", List.of("PROGRAM_COORDINATOR")), VALID, 403), "RTS_FORBIDDEN");
        r = post(token("x1", List.of("PUBLIC")), VALID, 403);
        assertEquals("Only a content creator of this program can do this", r.at("/params/errmsg").asText());
        assertError(post(pc(), VALID.replace("do_300", "do_399"), 404), "RTS_NOT_FOUND");
        assertEquals(3, savedGroups.size());
    }

    @Test
    void aCoordinatorsProgramLevelInteractionIsChangedByItsCreatorOrAProgramCoordinator() throws Exception {
        storeProgramItem("do_920", "nlt1");
        storeProgramItem("do_921", "nlt1");
        // viewed by the program's coordinators / trainers, not by Content Creators or outsiders
        get(pc(), readPath("do_100", "do_920", "do_300"), 200);
        get(trainer("smt1"), readPath("do_100", "do_920", "do_300"), 200);
        assertReadError(get(cc(), readPath("do_100", "do_920", "do_300"), 403), "RTS_FORBIDDEN");
        assertReadError(get(token("pc9", List.of("PROGRAM_COORDINATOR")), readPath("do_100", "do_920", "do_300"),
                403), "RTS_FORBIDDEN");
        // another trainer and Content Creators can't change it
        JsonNode r = put(trainer("smt1"), groupPath("do_100", "do_920"), UPDATE, 403);
        assertApiError(r, "api.rts.group.update", "RTS_FORBIDDEN");
        assertEquals("Only its creator or a Program Coordinator of this program can change this interaction",
                r.at("/params/errmsg").asText());
        assertApiError(put(cc(), groupPath("do_100", "do_920"), UPDATE, 403), "api.rts.group.update",
                "RTS_FORBIDDEN");
        assertApiError(delete(trainer("smt1"), readPath("do_100", "do_921", "do_300"), 403), "api.rts.group.delete",
                "RTS_FORBIDDEN");
        assertTrue(repo.updates.isEmpty());
        assertTrue(repo.deletes.isEmpty());
        // its creator edits it; any Program Coordinator of the program deletes it
        put(trainer("nlt1"), groupPath("do_100", "do_920"), UPDATE, 200);
        delete(pc(), readPath("do_100", "do_921", "do_300"), 200);
        assertEquals(1, repo.updates.size());
        assertEquals(1, repo.deletes.size());
    }

    @Test
    void contentCreatorsSearchOnlyTheContentCreatorsLibrary() throws Exception {
        String body = "{\"request\": {\"programId\": \"do_100\"}}";
        search(cc(), body, 200);
        assertEquals(java.util.Set.of("cc1", "cc3"), queries.get(0).createdByAny());
        search(pc(), body, 200); // coordinators also get the coordinators' own
        assertNull(queries.get(1).createdByAny());
        search(cc(), "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"batchId\": \"b1\"}}}", 403);
        assertEquals(2, queries.size());
    }

    @Test
    void coordinatorsCopyWithoutABatchAndContentCreatorsOnlyCopyTheirLibrary() throws Exception {
        storeProgramItem("do_920", "nlt1");
        // a PC copies the Content Creator's interaction as their own program-level one
        JsonNode r = copy(pc(), COPY, 200);
        assertTrue(r.at("/result/batchId").isNull(), r.toString());
        assertEquals("pc1", savedGroups.get(0).createdBy());
        assertNull(savedGroups.get(0).batchId());
        // ... and a trainer's one
        copy(trainer("smt1"), COPY.replace("do_900", "do_920"), 200);
        // into another session of the program too
        copy(pc(), COPY.replace("\"sessionId\": \"do_300\", \"batchId\"", "\"sessionId\": \"do_301\", \"batchId\""),
                200);
        // a Content Creator can't see a coordinator's interaction
        assertCopyError(copy(cc(), COPY.replace("do_900", "do_920"), 404), "RTS_NOT_FOUND");
        assertEquals(3, savedGroups.size());
    }

    @Test
    void aBatchInteractionIsReadAndChangedByThoseWhoManageTheBatch() throws Exception {
        storeBatchGroup("do_910", "b1"); // the NLT's batch
        JsonNode r = get(trainer("nlt1"), readPath("do_100", "do_910", "do_300"), 200);
        assertEquals("b1", r.at("/result/batchId").asText());
        r = put(trainer("nlt1"), groupPath("do_100", "do_910"), UPDATE, 200);
        assertEquals("b1", r.at("/result/batchId").asText());
        assertEquals("b1", indexed.get(indexed.size() - 1).batchId());
        delete(trainer("nlt1"), readPath("do_100", "do_910", "do_300"), 200);
        assertEquals(List.of("do_100|do_300|do_910"), repo.deletes);
        // the PC's own batch
        storeBatchGroup("do_921", "b2");
        get(pc(), readPath("do_100", "do_921", "do_300"), 200);
        put(pc(), groupPath("do_100", "do_921"), UPDATE, 200);
    }

    @Test
    void aProgramCoordinatorChangesAnotherOnesBatchToo() throws Exception {
        storeBatchGroup("do_910", "b1"); // the NLT's batch
        assertEquals("b1", get(pc(), readPath("do_100", "do_910", "do_300"), 200).at("/result/batchId").asText());
        put(pc(), groupPath("do_100", "do_910"), UPDATE, 200);
        delete(pc(), readPath("do_100", "do_910", "do_300"), 200);
        assertEquals(1, repo.updates.size());
        assertEquals(List.of("do_100|do_300|do_910"), repo.deletes);
    }

    @Test
    void othersInTheProgramMaySeeButNotChangeABatchInteraction() throws Exception {
        storeBatchGroup("do_920", "b2"); // the PC's batch
        get(trainer("nlt1"), readPath("do_100", "do_920", "do_300"), 200);
        get(trainer("smt1"), readPath("do_100", "do_920", "do_300"), 200);
        assertReadError(get(token("pc9", List.of("PROGRAM_COORDINATOR")), readPath("do_100", "do_920", "do_300"), 403),
                "RTS_FORBIDDEN"); // not on the program
        assertApiError(put(trainer("nlt1"), groupPath("do_100", "do_920"), UPDATE, 403), "api.rts.group.update",
                "RTS_FORBIDDEN");
        assertApiError(delete(trainer("smt1"), readPath("do_100", "do_920", "do_300"), 403), "api.rts.group.delete",
                "RTS_FORBIDDEN");
        // the program's content creator does not manage batches
        assertReadError(get(cc(), readPath("do_100", "do_920", "do_300"), 403), "RTS_FORBIDDEN");
        assertApiError(put(cc(), groupPath("do_100", "do_920"), UPDATE, 403), "api.rts.group.update", "RTS_FORBIDDEN");
        assertTrue(repo.updates.isEmpty());
        assertTrue(repo.deletes.isEmpty());
    }

    @Test
    void anEndedBatchsInteractionCanBeReadButNotChanged() throws Exception {
        storeBatchGroup("do_990", "b9");
        get(pc(), readPath("do_100", "do_990", "do_300"), 200);
        assertApiError(put(pc(), groupPath("do_100", "do_990"), UPDATE, 409), "api.rts.group.update",
                "RTS_BATCH_CLOSED");
        assertApiError(delete(pc(), readPath("do_100", "do_990", "do_300"), 409), "api.rts.group.delete",
                "RTS_BATCH_CLOSED");
        assertTrue(repo.updates.isEmpty());
        assertTrue(repo.deletes.isEmpty());
    }

    @Test
    void anInteractionOfABatchNoLongerInTheProgramIs404() throws Exception {
        storeBatchGroup("do_930", "b-gone");
        JsonNode r = get(pc(), readPath("do_100", "do_930", "do_300"), 404);
        assertReadError(r, "RTS_NOT_FOUND");
        assertEquals("Batch not found in this program", r.at("/params/errmsg").asText());
    }

    @Test
    void unknownInteractionIs404AndOutsidersLearnNothing() throws Exception {
        assertReadError(get(pc(), readPath("do_100", "do_999", "do_300"), 404), "RTS_NOT_FOUND");
        // someone who is no member gets 403 whether or not the interaction exists
        assertReadError(get(token("pc9", List.of("PROGRAM_COORDINATOR")), readPath("do_100", "do_999", "do_300"), 403),
                "RTS_FORBIDDEN");
    }

    // ── #6 Search ──────────

    JsonNode search(String token, String body, int status) throws Exception {
        WebTestClient.RequestBodySpec spec = client.post().uri("/rts/v1/question-group/search")
                .contentType(MediaType.APPLICATION_JSON);
        if (token != null) {
            spec.header("x-authenticated-user-token", token);
        }
        byte[] bytes = spec.bodyValue(body).exchange().expectStatus().isEqualTo(status)
                .expectBody().returnResult().getResponseBody();
        return MAPPER.readTree(bytes);
    }

    static void assertSearchError(JsonNode r, String code) {
        assertEquals("FAILED", r.at("/params/status").asText());
        assertEquals(code, r.at("/params/err").asText(), r.toString());
        assertEquals("api.rts.group.search", r.at("/id").asText());
    }

    @Test
    void searchMarksLaunchedInteractionsLocked() throws Exception {
        libraryResult = Mono.just(new QuestionGroupSearch.Page(1, List.of(new QuestionGroupSearch.Hit("do_901",
                "Design Understanding", "do_100", "do_300", null, "cc1", T0, "LOCKED"))));
        JsonNode r = search(cc(), "{\"request\": {\"programId\": \"do_100\"}}", 200);
        assertTrue(r.at("/result/items/0/locked").asBoolean());
    }

    @Test
    void searchReturnsThePageInTheContractShape() throws Exception {
        libraryResult = Mono.just(new QuestionGroupSearch.Page(2, List.of(
                new QuestionGroupSearch.Hit("do_901", "Design Understanding", "do_100", "do_300", null, "cc1", T0),
                new QuestionGroupSearch.Hit("do_902", "Quick poll", "do_100", "do_301", null, "cc3", null))));
        JsonNode r = search(cc(), "{\"request\": {\"programId\": \"do_100\", \"page\": 1, \"limit\": 5}}", 200);
        assertEquals("api.rts.group.search", r.at("/id").asText());
        assertEquals(2, r.at("/result/totalCount").asInt());
        JsonNode i0 = r.at("/result/items/0");
        List<String> fields = new ArrayList<>();
        i0.fieldNames().forEachRemaining(fields::add);
        assertEquals(List.of("rtsQuestionGroupId", "title", "programId", "sessionId", "batchId", "createdBy", "createdOn",
                "locked"), fields);
        assertFalse(i0.at("/locked").asBoolean(), "an ACTIVE interaction is not locked");
        assertEquals("do_100", i0.at("/programId").asText(), "Copy needs the source program");
        assertEquals("do_901", i0.at("/rtsQuestionGroupId").asText());
        assertEquals("2026-12-02T10:00:00.123Z", i0.at("/createdOn").asText());
        assertTrue(r.at("/result/items/1/createdOn").isNull());
        assertEquals(List.of(java.util.Arrays.asList("do_100", null, 5, 5)), searches, "all of the program, from = page x limit");
    }

    @Test
    void searchCreatedByFiltersOnThatUserAndDefaultsApply() throws Exception {
        search(cc(), "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"createdBy\": \"cc3\"}}}", 200);
        assertEquals(List.of(java.util.Arrays.asList("do_100", "cc3", 0, 20)), searches);
    }

    @Test
    void searchIsOnlyForContentCreatorsOfTheProgram() throws Exception {
        String body = "{\"request\": {\"programId\": \"do_100\"}}";
        assertSearchError(search(null, body, 401), "RTS_UNAUTHORIZED");
        assertSearchError(search(token("cc9", List.of("CONTENT_CREATOR")), body, 403), "RTS_FORBIDDEN");
        assertSearchError(search(token("cc1", List.of("PUBLIC")), body, 403), "RTS_FORBIDDEN");
        assertTrue(searches.isEmpty(), "the index is not queried for someone who may not see the program");
    }

    // ── #6 Search for Program Coordinators and trainers ──────────

    @Test
    void coordinatorsAndTrainersSearchTheContentCreatorsLibrary() throws Exception {
        String body = "{\"request\": {\"programId\": \"do_100\"}}";
        search(pc(), body, 200);
        search(trainer("smt1"), body, 200);
        assertEquals(2, queries.size());
        assertNull(queries.get(0).batchId(), "program-level interactions");
        assertSearchError(search(token("pc9", List.of("PROGRAM_COORDINATOR")), body, 403), "RTS_FORBIDDEN");
        assertEquals(2, queries.size());
    }

    @Test
    void aBatchsInteractionsAreSearchedByTheProgramsCoordinatorsAndTrainers() throws Exception {
        libraryResult = Mono.just(new QuestionGroupSearch.Page(1, List.of(
                new QuestionGroupSearch.Hit("do_910", "Batch poll", "do_100", "do_300", "b1", "nlt1", T0))));
        String body = "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"batchId\": \"b1\", "
                + "\"sessionId\": \"do_300\", \"createdBy\": \"nlt1\"}}}";
        JsonNode r = search(pc(), body, 200); // not the PC's batch: viewing is allowed
        assertEquals("b1", r.at("/result/items/0/batchId").asText());
        assertEquals(new QuestionGroupSearch.Query("do_100", "do_300", "b1", "nlt1", 0, 20), queries.get(0));
        search(trainer("smt1"), body, 200);
    }

    @Test
    void aContentCreatorCannotSearchABatch() throws Exception {
        String body = "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"batchId\": \"b1\"}}}";
        JsonNode r = search(cc(), body, 403);
        assertSearchError(r, "RTS_FORBIDDEN");
        assertEquals("Only a coordinator or trainer of this program can do this", r.at("/params/errmsg").asText());
        assertTrue(queries.isEmpty());
        // a session filter on the library is fine for them
        search(cc(), "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"sessionId\": \"do_300\"}}}", 200);
        assertEquals("do_300", queries.get(0).sessionId());
    }

    @Test
    void sessionAndBatchFiltersNeedAProgramAndValidIds() throws Exception {
        JsonNode r = search(cc(), "{\"request\": {\"filters\": {\"batchId\": \"b1\", \"sessionId\": \"do_300\"}}}", 400);
        assertSearchError(r, "RTS_INVALID_REQUEST");
        assertTrue(r.at("/params/errmsg").asText().contains("filters.batchId"), r.toString());
        assertTrue(r.at("/params/errmsg").asText().contains("filters.sessionId"), r.toString());
        r = search(pc(), "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"batchId\": \"b 1\"}}}", 400);
        assertTrue(r.at("/params/errmsg").asText().contains("filters.batchId"), r.toString());
        r = search(pc(), "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"sessionId\": \"x;1\"}}}", 400);
        assertTrue(r.at("/params/errmsg").asText().contains("filters.sessionId"), r.toString());
        assertTrue(queries.isEmpty());
    }

    @Test
    void searchValidatesTheBody() throws Exception {
        assertSearchError(search(cc(), "{\"request\": {\"programId\": \"prog\"}}", 400), "RTS_INVALID_REQUEST");
        JsonNode r = search(cc(), "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"createdBy\": \"cc3 OR 1\"}}}", 400);
        assertTrue(r.at("/params/errmsg").asText().contains("filters.createdBy"), r.toString());
        assertSearchError(search(cc(), "{\"request\": {\"programId\": \"do_100\", \"limit\": 51}}", 400),
                "RTS_INVALID_REQUEST");
        assertSearchError(search(cc(), "{\"request\": {\"programId\": \"do_100\", \"page\": -1}}", 400),
                "RTS_INVALID_REQUEST");
        assertSearchError(search(cc(), "{\"request\": {\"programId\": \"do_100\", \"page\": 200, \"limit\": 50}}", 400),
                "RTS_INVALID_REQUEST");
        assertSearchError(search(cc(), "{\"request\": {\"programId\": \"do_100\", \"filters\": {\"orgId\": \"x\"}}}", 400),
                "RTS_INVALID_REQUEST");
        assertSearchError(search(cc(), "{\"request\": {\"programId\": \"do_100\", \"limit\": \"20\"}}", 400),
                "RTS_INVALID_REQUEST");
        assertSearchError(search(cc(), "{}", 400), "RTS_INVALID_REQUEST");
        assertTrue(searches.isEmpty());
    }

    @Test
    void searchWithoutProgramIdListsOnlyTheCallersOwnInAllPrograms() throws Exception {
        libraryResult = Mono.just(new QuestionGroupSearch.Page(1, List.of(
                new QuestionGroupSearch.Hit("do_951", "From another program", "do_500", "do_600", null, "cc1", T0))));
        JsonNode r = search(cc(), "{\"request\": {\"page\": 1, \"limit\": 10}}", 200);
        assertEquals("do_500", r.at("/result/items/0/programId").asText());
        assertEquals(List.of(java.util.Arrays.asList(null, "cc1", 10, 10)), searches, "createdBy from the token");
        search(cc(), "{\"request\": {\"filters\": {\"createdBy\": \"cc1\"}}}", 200);
        assertEquals(java.util.Arrays.asList(null, "cc1", 0, 20), searches.get(1), "own id in the filter is fine");
        assertEquals(0, programCalls.get(), "no program to check");
    }

    @Test
    void coordinatorsAndTrainersSearchTheirOwnInAllProgramsWithoutProgramId() throws Exception {
        search(pc(), "{\"request\": {\"filters\": {}, \"page\": 0, \"limit\": 10}}", 200);
        search(trainer("nlt1"), "{\"request\": {}}", 200);
        assertEquals(java.util.Arrays.asList(null, "pc1", 0, 10), searches.get(0), "createdBy from the token");
        assertEquals(java.util.Arrays.asList(null, "nlt1", 0, 20), searches.get(1));
        assertNull(queries.get(0).batchId(), "program-level only");
        assertEquals(0, programCalls.get(), "no program to check");
        assertEquals(0, coordinatorCalls.get(), "no program membership to check");
        // still never someone else's
        assertSearchError(search(pc(), "{\"request\": {\"filters\": {\"createdBy\": \"cc1\"}}}", 400),
                "RTS_INVALID_REQUEST");
        assertEquals(2, searches.size());
    }

    @Test
    void searchWithoutProgramIdNeverListsSomeoneElses() throws Exception {
        String body = "{\"request\": {\"filters\": {\"createdBy\": \"cc3\"}}}";
        JsonNode r = search(cc(), body, 400);
        assertSearchError(r, "RTS_INVALID_REQUEST");
        assertTrue(r.at("/params/errmsg").asText().contains("filters.createdBy: must be your own user id"), r.toString());
        JsonNode learner = search(token("cc1", List.of("PUBLIC")), "{\"request\": {}}", 403);
        assertSearchError(learner, "RTS_FORBIDDEN");
        assertEquals("Only a content creator, coordinator or trainer can do this", learner.at("/params/errmsg").asText());
        assertSearchError(search(null, "{\"request\": {}}", 401), "RTS_UNAUTHORIZED");
        assertTrue(searches.isEmpty());
    }

    @Test
    void searchWhenTheIndexIsDownIs503() throws Exception {
        libraryResult = Mono.error(RtsApiException.tryAgain());
        assertSearchError(search(cc(), "{\"request\": {\"programId\": \"do_100\"}}", 503), "RTS_TRY_AGAIN");
    }

    @Test
    void searchIsNotRateLimited() throws Exception {
        redisCount.set(1000L);
        search(cc(), "{\"request\": {\"programId\": \"do_100\"}}", 200);
    }

    // ── #5 Copy ──────────

    static final String COPY = """
            { "request": { "programId": "do_100", "sessionId": "do_300", "rtsQuestionGroupId": "do_900",
              "target": { "programId": "do_100", "sessionId": "do_300", "batchId": null } } }
            """;

    JsonNode copy(String token, String body, int status) throws Exception {
        WebTestClient.RequestBodySpec spec = client.post().uri("/rts/v1/question-group/copy")
                .contentType(MediaType.APPLICATION_JSON);
        if (token != null) {
            spec.header("x-authenticated-user-token", token);
        }
        byte[] bytes = spec.bodyValue(body).exchange().expectStatus().isEqualTo(status)
                .expectBody().returnResult().getResponseBody();
        return MAPPER.readTree(bytes);
    }

    static void assertCopyError(JsonNode r, String code) {
        assertApiError(r, "api.rts.group.copy", code);
    }

    @Test
    void copyCreatesANewInteractionFromTheSourceWithNewQuestionIds() throws Exception {
        storeGroup("ACTIVE");
        // cc3 is a creator of the program (creatorContacts) but not the source's author: the copy is cc3's
        JsonNode r = copy(token("cc3", List.of("CONTENT_CREATOR")), COPY, 200);
        assertEquals("api.rts.group.copy", r.at("/id").asText());
        JsonNode g = r.at("/result");
        List<String> fields = new ArrayList<>();
        g.fieldNames().forEachRemaining(fields::add);
        assertEquals(List.of("rtsQuestionGroupId", "sourceRtsQuestionGroupId", "programId", "sessionId", "batchId", "questionCount",
                "updatedOn", "questions"), fields, "contract order");
        String newId = g.at("/rtsQuestionGroupId").asText();
        assertTrue(newId.matches("do_\\d{19}") && !newId.equals(GROUP), newId);
        assertEquals(GROUP, g.at("/sourceRtsQuestionGroupId").asText());
        assertEquals("do_100", g.at("/programId").asText());
        assertEquals("do_300", g.at("/sessionId").asText());
        assertTrue(g.at("/batchId").isNull());
        assertEquals(2, g.at("/questionCount").asInt(), "the source's DELETED question is not copied");
        JsonNode q0 = g.at("/questions/0");
        assertFalse(q0.at("/questionId").asText().equals("8f0e1c2a-cb2e-11f0-9d1b-6b1f3c0a1e01"), "new questionId");
        assertEquals("SINGLE", q0.at("/type").asText());
        assertEquals("GRADED", q0.at("/mode").asText());
        assertEquals("Which principle?", q0.at("/text").asText());
        assertEquals("https://bucket.example/q1.png", q0.at("/questionImageUrl").asText());
        assertEquals("https://bucket.example/o1.png", q0.at("/options/0/imageUrl").asText());
        assertEquals("o1", q0.at("/correctOptionIds/0").asText());
        assertEquals("WORD_CLOUD", g.at("/questions/1/type").asText());
        assertEquals(20, g.at("/questions/1/maxChars").asInt());

        QuestionGroupRepositoryImpl.GroupRow saved = savedGroups.get(0);
        assertEquals(newId, saved.groupId());
        assertEquals(GROUP, saved.sourceGroupId());
        assertEquals("Design Understanding (Copy)", saved.title());
        assertEquals("Session check-in", saved.description());
        assertEquals("cc3", saved.createdBy(), "the copier, from the token");
        assertEquals("ACTIVE", saved.status());
        assertEquals(2, savedQuestions.get(0).size());
        assertEquals(1, indexed.size());
        assertEquals(newId, indexed.get(0).groupId());
        assertTrue(repo.updates.isEmpty() && repo.deletes.isEmpty(), "the source is not changed");
    }

    @Test
    void copyUsesTheGivenTitleOrShortensTheDefaultToFit() throws Exception {
        storeGroup("ACTIVE");
        copy(cc(), COPY.replace("\"target\"", "\"title\": \"  My version  \", \"target\""), 200);
        assertEquals("My version", savedGroups.get(0).title());

        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", "do_901", null, "T".repeat(200),
                null,
                null, "ACTIVE", "cc1", T0, "cc1", T0), List.of(new QuestionGroupRepositoryImpl.StoredQuestion(
                UUID.randomUUID(), "TEXT", null, "{\"text\":\"Q\"}", 100, "ACTIVE")));
        copy(cc(), COPY.replace("\"rtsQuestionGroupId\": \"do_900\"", "\"rtsQuestionGroupId\": \"do_901\""), 200);
        String title = savedGroups.get(1).title();
        assertEquals(200, title.length());
        assertTrue(title.endsWith(" (Copy)"), title);
    }

    @Test
    void aLaunchedInteractionCanBeCopied() throws Exception {
        storeGroup("ACTIVE");
        repo.launched.add("do_100|do_300|" + GROUP);
        assertEquals(GROUP, copy(cc(), COPY, 200).at("/result/sourceRtsQuestionGroupId").asText());
    }

    @Test
    void copyOfAMissingOrDeletedSourceFails() throws Exception {
        assertCopyError(copy(cc(), COPY, 404), "RTS_NOT_FOUND");
        storeGroup("ACTIVE");
        assertCopyError(copy(cc(), COPY.replace("\"sessionId\": \"do_300\", \"rtsQuestionGroupId\"",
                "\"sessionId\": \"do_301\", \"rtsQuestionGroupId\""), 404), "RTS_NOT_FOUND");
        storeGroup("DELETED");
        assertCopyError(copy(cc(), COPY, 409), "RTS_GROUP_DELETED");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void copyChecksTheTargetSession() throws Exception {
        storeGroup("ACTIVE");
        String full = COPY.replace("\"sessionId\": \"do_300\", \"batchId\"", "\"sessionId\": \"do_301\", \"batchId\"");
        assertCopyError(copy(cc(), full, 409), "RTS_RESOURCE_LIMIT_REACHED");
        String unknown = COPY.replace("\"sessionId\": \"do_300\", \"batchId\"", "\"sessionId\": \"do_399\", \"batchId\"");
        assertCopyError(copy(cc(), unknown, 404), "RTS_NOT_FOUND");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void copyIsOnlyForContentCreatorsOfTheProgram() throws Exception {
        storeGroup("ACTIVE");
        assertCopyError(copy(null, COPY, 401), "RTS_UNAUTHORIZED");
        assertCopyError(copy(token("cc9", List.of("CONTENT_CREATOR")), COPY, 403), "RTS_FORBIDDEN");
        assertCopyError(copy(token("cc1", List.of("PUBLIC")), COPY, 403), "RTS_FORBIDDEN");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void copyValidatesTheBody() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = copy(cc(), "{\"request\": {\"programId\": \"do_100\", \"sessionId\": \"do_300\", "
                + "\"rtsQuestionGroupId\": \"do_900\"}}", 400);
        assertEquals("target: is required", r.at("/params/errmsg").asText());
        r = copy(cc(), COPY.replace("\"target\": { \"programId\": \"do_100\"", "\"target\": { \"programId\": \"p 1\""), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("target.programId: must be a content id"), r.toString());
        r = copy(cc(), COPY.replace("\"rtsQuestionGroupId\": \"do_900\"", "\"rtsQuestionGroupId\": \"x' OR 1=1\""), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("rtsQuestionGroupId: must be a content id"), r.toString());
        r = copy(cc(), COPY.replace("\"target\"", "\"title\": \"" + "x".repeat(201) + "\", \"target\""), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("title: at most 200"), r.toString());
        r = copy(cc(), COPY.replace("\"target\"", "\"createdBy\": \"cc9\", \"target\""), 400);
        assertEquals("Unknown field: createdBy", r.at("/params/errmsg").asText());
        r = copy(cc(), COPY.replace("\"batchId\": null", "\"batchId\": \"b 1\""), 400);
        assertTrue(r.at("/params/errmsg").asText().contains("target.batchId"), r.toString());
        assertCopyError(copy(cc(), "{}", 400), "RTS_INVALID_REQUEST");
        assertTrue(savedGroups.isEmpty());
    }

    // ── #5 Copy into another program ("Use existing" from the creator's other programs) ──────────

    static final String COPY_TO_OTHER = COPY.replace("\"target\": { \"programId\": \"do_100\", \"sessionId\": \"do_300\"",
            "\"target\": { \"programId\": \"do_500\", \"sessionId\": \"do_600\"");

    /** A second program do_500 (offline session do_600, no resources yet) with the given creator. */
    void otherProgram(String creator) throws Exception {
        ProgramView first = ProgramView.of(MAPPER.readTree(PROGRAM_JSON), MAPPER);
        ProgramView second = ProgramView.of(MAPPER.readTree("""
                { "identifier": "do_500", "status": "Draft", "channel": "org1", "createdBy": "%s",
                  "children": [ { "identifier": "do_600", "primaryCategory": "Offline Session", "sessionResources": [] } ] }
                """.formatted(creator)), MAPPER);
        programs.set(id -> Mono.just("do_500".equals(id) ? second : first));
    }

    @Test
    void copyIntoAnotherOfTheCallersProgramsSavesItThere() throws Exception {
        otherProgram("cc1");
        storeGroup("ACTIVE"); // created by cc1 in do_100
        JsonNode g = copy(cc(), COPY_TO_OTHER, 200).at("/result");
        String newId = g.at("/rtsQuestionGroupId").asText();
        assertTrue(!newId.equals(GROUP), newId);
        assertEquals(GROUP, g.at("/sourceRtsQuestionGroupId").asText());
        assertEquals("do_500", g.at("/programId").asText());
        assertEquals("do_600", g.at("/sessionId").asText());
        assertEquals(2, g.at("/questionCount").asInt());
        QuestionGroupRepositoryImpl.GroupRow saved = savedGroups.get(0);
        assertEquals("do_500", saved.programId(), "the copy belongs to the target program");
        assertEquals("do_600", saved.sessionId());
        assertEquals(GROUP, saved.sourceGroupId());
        assertEquals("cc1", saved.createdBy());
        assertEquals("do_500", indexed.get(0).programId());
        assertTrue(repo.updates.isEmpty() && repo.deletes.isEmpty(), "the source is not changed");
    }

    @Test
    void fromAnotherProgramOnlyTheCallersOwnInteractionCanBeCopied() throws Exception {
        otherProgram("cc3");
        storeGroup("ACTIVE"); // created by cc1; cc3 is a creator of both programs, but not the source's author
        assertCopyError(copy(token("cc3", List.of("CONTENT_CREATOR")), COPY_TO_OTHER, 404), "RTS_NOT_FOUND");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void aBatchInteractionIsNotCopiedFromAnotherProgram() throws Exception {
        otherProgram("cc1");
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", GROUP, "b1", "Batch one", null,
                null,
                "ACTIVE", "cc1", T0, "cc1", T0), List.of(new QuestionGroupRepositoryImpl.StoredQuestion(UUID.randomUUID(),
                "TEXT", null, "{\"text\":\"Q\"}", 100, "ACTIVE")));
        assertCopyError(copy(cc(), COPY_TO_OTHER, 404), "RTS_NOT_FOUND");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void copyIntoAnotherProgramNeedsItsContentCreator() throws Exception {
        otherProgram("cc5");
        storeGroup("ACTIVE");
        assertCopyError(copy(cc(), COPY_TO_OTHER, 403), "RTS_FORBIDDEN");
        otherProgram("cc1");
        assertCopyError(copy(cc(), COPY_TO_OTHER.replace("do_600", "do_699"), 404), "RTS_NOT_FOUND");
        assertCopyError(copy(cc(), COPY_TO_OTHER.replace("\"rtsQuestionGroupId\": \"do_900\"", "\"rtsQuestionGroupId\": \"do_999\""), 404),
                "RTS_NOT_FOUND");
        storeGroup("DELETED");
        assertCopyError(copy(cc(), COPY_TO_OTHER, 409), "RTS_GROUP_DELETED");
        assertTrue(savedGroups.isEmpty());
    }

    // ── #5 Copy into a batch (Program Coordinator / trainer) ──────────

    static String toBatch(String batchId) {
        return COPY.replace("\"batchId\": null", "\"batchId\": \"" + batchId + "\"");
    }

    @Test
    void aProgramCoordinatorCopiesAContentCreatorsInteractionIntoABatch() throws Exception {
        storeGroup("ACTIVE");
        JsonNode r = copy(pc(), toBatch("b2"), 200);
        assertEquals("b2", r.at("/result/batchId").asText());
        assertEquals(GROUP, r.at("/result/sourceRtsQuestionGroupId").asText());
        assertEquals(2, r.at("/result/questionCount").asInt());
        QuestionGroupRepositoryImpl.GroupRow saved = savedGroups.get(0);
        assertEquals("b2", saved.batchId());
        assertEquals("pc1", saved.createdBy());
        assertEquals(GROUP, saved.sourceGroupId());
        assertEquals("b2", indexed.get(0).batchId());
        // also into another one's batch (here an NLT's): a PC manages every batch of the program
        assertEquals("b1", copy(pc(), toBatch("b1"), 200).at("/result/batchId").asText());
    }

    @Test
    void aTrainerCopiesAnotherBatchsInteractionIntoTheirOwnBatch() throws Exception {
        storeBatchGroup("do_920", "b2"); // the PC's batch: any coordinator / trainer of the program may view it
        JsonNode r = copy(trainer("nlt1"), toBatch("b1").replace("do_900", "do_920"), 200);
        assertEquals("b1", r.at("/result/batchId").asText());
        assertEquals("do_920", r.at("/result/sourceRtsQuestionGroupId").asText());
    }

    @Test
    void copyIntoABatchNeedsRightsOnThatBatchBeforeTheSourceIsLookedAt() throws Exception {
        storeGroup("ACTIVE");
        // an NLT (MANAGE_OWN_BATCHES) into the PC's batch: 403, also for a source that doesn't exist
        JsonNode r = copy(trainer("nlt1"), toBatch("b2"), 403);
        assertCopyError(r, "RTS_FORBIDDEN");
        assertEquals("You can't manage interactions of this batch", r.at("/params/errmsg").asText());
        assertCopyError(copy(trainer("nlt1"), toBatch("b2").replace("do_900", "do_999"), 403), "RTS_FORBIDDEN");
        assertCopyError(copy(trainer("smt1"), toBatch("b1"), 403), "RTS_FORBIDDEN"); // type not in batchSettings
        // a content creator (no coordinator role) can't copy into a batch
        r = copy(cc(), toBatch("b2"), 403);
        assertEquals("Only a coordinator or trainer of this program can do this", r.at("/params/errmsg").asText());
        assertCopyError(copy(token("pc9", List.of("PROGRAM_COORDINATOR")), toBatch("b2"), 403), "RTS_FORBIDDEN");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void copyIntoABatchChecksTheBatchSourceAndSession() throws Exception {
        storeGroup("ACTIVE");
        assertEquals("Batch not found in this program",
                copy(pc(), toBatch("b404"), 404).at("/params/errmsg").asText());
        assertCopyError(copy(pc(), toBatch("b9"), 409), "RTS_BATCH_CLOSED");
        assertCopyError(copy(pc(), toBatch("b2").replace("do_900", "do_999"), 404), "RTS_NOT_FOUND");
        assertCopyError(copy(pc(), toBatch("b2").replace("\"sessionId\": \"do_300\", \"batchId\"",
                "\"sessionId\": \"do_399\", \"batchId\""), 404), "RTS_NOT_FOUND");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void copyIntoABatchIsOnlyWithinTheSameProgram() throws Exception {
        JsonNode r = copy(pc(), toBatch("b2").replace("\"target\": { \"programId\": \"do_100\"",
                "\"target\": { \"programId\": \"do_500\""), 400);
        assertCopyError(r, "RTS_INVALID_REQUEST");
        assertTrue(r.at("/params/errmsg").asText().contains("target.programId"), r.toString());
        assertEquals(0, programCalls.get(), "refused before anything is read");
    }

    @Test
    void copyIntoABatchCountsAgainstTheBatchSessionLimit() throws Exception {
        storeGroup("ACTIVE");
        for (int i = 0; i < 3; i++) {
            storeBatchGroup("do_93" + i, "b2");
        }
        JsonNode r = copy(pc(), toBatch("b2"), 409);
        assertCopyError(r, "RTS_RESOURCE_LIMIT_REACHED");
        assertEquals("This batch already has 3 interactions in this session", r.at("/params/errmsg").asText());
    }

    @Test
    void aContentCreatorCannotCopyABatchInteraction() throws Exception {
        storeBatchGroup("do_920", "b2");
        assertCopyError(copy(cc(), COPY.replace("do_900", "do_920"), 404), "RTS_NOT_FOUND");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void aSourceThatNoLongerMeetsTheRulesIsNotCopied() throws Exception {
        client = client(TestSettings.settings(60, List.of())); // image domains no longer allowed
        storeGroup("ACTIVE");
        JsonNode r = copy(cc(), COPY, 400);
        assertCopyError(r, "RTS_INVALID_REQUEST");
        String msg = r.at("/params/errmsg").asText();
        assertTrue(msg.startsWith("The interaction being copied no longer meets the current rules:"), msg);
        assertTrue(msg.contains("questions[0].questionImageUrl"), msg);
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void copyIsRateLimitedAndNeedsJson() throws Exception {
        storeGroup("ACTIVE");
        WebTestClient.RequestBodySpec spec = client.post().uri("/rts/v1/question-group/copy")
                .contentType(MediaType.TEXT_PLAIN);
        spec.header("x-authenticated-user-token", cc());
        spec.bodyValue(COPY).exchange().expectStatus().isEqualTo(415);
        redisCount.set(1000L);
        assertCopyError(copy(cc(), COPY, 429), "RTS_TOO_MANY_REQUESTS");
        assertTrue(savedGroups.isEmpty());
    }

    @Test
    void copyWhenTheStoreIsDownIs503() throws Exception {
        storeGroup("ACTIVE");
        repo.readError = RtsApiException.tryAgain();
        assertCopyError(copy(cc(), COPY, 503), "RTS_TRY_AGAIN");
        repo.readError = null;
        repo.createResult = Mono.error(RtsApiException.tryAgain());
        assertCopyError(copy(cc(), COPY, 503), "RTS_TRY_AGAIN");
        assertTrue(indexed.isEmpty(), "nothing is indexed when the write fails");
    }

    @Test
    void unreadableStoredQuestionIs500() throws Exception {
        repo.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", GROUP, null, "T", null, null,
                "ACTIVE", "cc1", T0, "cc1", T0), List.of(new QuestionGroupRepositoryImpl.StoredQuestion(UUID.randomUUID(),
                "TEXT", null, "not json", 100, "ACTIVE")));
        assertCopyError(copy(cc(), COPY, 500), "RTS_SERVER_ERROR");
        assertTrue(savedGroups.isEmpty());
    }
}
