package com.igot.cb.rtsapi.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.JwtIdentityVerifier;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUserResolver;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer;
import com.igot.cb.rtsapi.service.QuestionGroupService;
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
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

/** #1 Create through HTTP: real token check (RS256), real validation and access rules; fakes for the stores. */
class QuestionGroupControllerTest {

    static final String ISSUER = "https://igot.example/auth/realms/sunbird";
    static final String PROGRAM_JSON = """
            { "identifier": "do_100", "status": "Draft", "channel": "org1", "createdBy": "cc1",
              "creatorContacts": "[{\\"id\\":\\"cc3\\"}]",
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

    final List<QuestionGroupRepository.GroupRow> savedGroups = new ArrayList<>();
    final List<List<QuestionGroupRepository.QuestionRow>> savedQuestions = new ArrayList<>();
    final List<QuestionGroupIndexer.GroupDocument> indexed = new ArrayList<>();
    final AtomicReference<Function<String, Mono<ProgramView>>> programs = new AtomicReference<>();
    final AtomicReference<Mono<Void>> repoResult = new AtomicReference<>(Mono.empty());
    final AtomicReference<Long> redisCount = new AtomicReference<>(1L);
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
        client = client(TestSettings.settings(), "jwt");
    }

    WebTestClient client(RtsApiSettings settings, String identity) throws Exception {
        RtsSettings.Jwt jwt = new RtsSettings.Jwt("", Base64.getEncoder().encodeToString(keys.getPublic().getEncoded()),
                "", ISSUER, "", "", "realm_access.roles", List.of("PROGRAM_COORDINATOR"));
        RtsSettings rts = new RtsSettings(null, null, null, null,
                new RtsSettings.Auth("pass", identity, jwt, Duration.ofSeconds(60), "demo", "/rts/ws", List.of()), null);
        RequestUserResolver users = new RequestUserResolver(new JwtIdentityVerifier(rts), settings, rts);

        ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ReactiveValueOperations<String, String> ops = mock(ReactiveValueOperations.class);
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.increment(anyString())).thenAnswer(i -> Mono.just(redisCount.get()));
        when(redis.expire(anyString(), any(Duration.class))).thenReturn(Mono.just(true));

        ProgramClient programClient = id -> Mono.defer(() -> programs.get().apply(id));
        QuestionGroupRepository repo = (g, q) -> {
            savedGroups.add(g);
            savedQuestions.add(q);
            return repoResult.get();
        };
        QuestionGroupIndexer indexer = d -> {
            indexed.add(d);
            return Mono.empty();
        };
        QuestionGroupService service = new QuestionGroupService(new QuestionGroupValidator(settings), programClient,
                new AccessPolicy(settings), repo, indexer, new IdGenerator(), MAPPER, settings);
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
        String groupId = r.at("/result/groupId").asText();
        assertTrue(groupId.matches("do_\\d{19}"), groupId);
        assertEquals("do_100", r.at("/result/programId").asText());
        assertEquals("do_300", r.at("/result/sessionId").asText());
        assertTrue(r.at("/result/batchId").isNull());
        assertEquals(2, r.at("/result/questionCount").asInt());
        assertTrue(r.at("/result/link").isMissingNode(), "no link object any more");

        QuestionGroupRepository.GroupRow g = savedGroups.get(0);
        assertEquals(groupId, g.groupId());
        assertEquals("do_100", g.programId());
        assertEquals("do_300", g.sessionId());
        assertNull(g.batchId(), "Content Creator interaction: no batch");
        assertEquals("cc1", g.createdBy(), "creator from the token");
        assertEquals("ACTIVE", g.status());
        assertNull(g.sourceGroupId());
        assertEquals(r.at("/result/updatedOn").asText(), g.createdOn().toString());

        List<QuestionGroupRepository.QuestionRow> qs = savedQuestions.get(0);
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
    void demoIdentityIsRefusedUnlessAllowed() throws Exception {
        client = client(TestSettings.settings(), "demo");
        assertError(post(cc(), VALID, 401), "RTS_UNAUTHORIZED");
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

    @Test
    void batchPlacementIsNotAvailableYet() throws Exception {
        assertError(post(cc(), VALID.replace("\"sessionId\"", "\"batchId\": \"B1\", \"sessionId\""), 403),
                "RTS_FORBIDDEN");
        post(cc(), VALID.replace("\"sessionId\"", "\"batchId\": \"\", \"sessionId\""), 200);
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
        repoResult.set(Mono.error(RtsApiException.tryAgain()));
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
}
