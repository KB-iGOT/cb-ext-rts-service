package com.igot.cb.rtsapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.JwtIdentityVerifier;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.auth.RequestUserResolver;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.model.CreateGroupBody;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer;
import com.igot.cb.rtsapi.search.QuestionGroupSearch;
import com.igot.cb.rtsapi.service.QuestionGroupService;
import com.igot.cb.rtsapi.service.SourceResolver;
import com.igot.cb.rtsapi.support.IdGenerator;
import com.igot.cb.rtsapi.support.RateLimiter;
import com.igot.cb.rtsapi.validation.QuestionGroupValidator;
import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.lang.management.ManagementFactory;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveHashOperations;
import reactor.blockhound.BlockHound;
import reactor.blockhound.BlockingOperationError;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * The question-group paths (#1 Create, #2 Read, #3 Update, #4 Delete, #5 Copy, #6 Search) must not block: request threads are the Netty event-loop threads shared with every live
 * WebSocket. Runs the real token check, rate limiter, validator, access rules, id generation and JSON building on a
 * non-blocking (parallel) thread with BlockHound installed; any blocking call fails the test. Cassandra, content-service
 * and Elasticsearch are fakes here (their real non-blocking clients are covered by the IT and by ReactiveCqlTemplate /
 * WebClient themselves).
 *
 * <p>Runs in its own JVM (surefire execution "blockhound-test"), because BlockHound.install() is global.
 */
class QuestionGroupCreateBlockHoundTest {

    static final String ISSUER = "https://igot.example/auth/realms/sunbird";
    static final String PROGRAM_JSON = """
            { "identifier": "do_100", "status": "Draft", "channel": "org1", "createdBy": "cc1",
              "children": [ { "identifier": "do_300", "primaryCategory": "Offline Session", "sessionResources": [] } ] }
            """;
    static final ObjectMapper MAPPER = new ObjectMapper();

    static KeyPair keys;
    static RequestUserResolver users;
    static RateLimiter rateLimiter;
    static QuestionGroupService service;
    static final FakeQuestionGroupRepository FAKE = new FakeQuestionGroupRepository();
    static final QuestionGroupSearch LIBRARY = q -> Mono.just(new QuestionGroupSearch.Page(1, List.of(
            new QuestionGroupSearch.Hit("do_g1", "T", "do_100", "do_300", null, "cc1", java.time.Instant.parse("2026-12-01T10:00:00Z")))));

    static final String BLOCKHOUND_JVM_FLAG = "-XX:+AllowRedefinitionToAddDeleteMethods";

    @BeforeAll
    static void setUp() throws Exception {
        // BlockHound.install() is global for the JVM, so it runs only in the pom's own blockhound-test JVM (the one
        // started with AllowRedefinitionToAddDeleteMethods). A build that runs this class with the other tests (a
        // -Dtest filter skips the pom's excludes) skips it: installing there would fail, or break the other tests.
        Assumptions.assumeTrue(ManagementFactory.getRuntimeMXBean().getInputArguments().contains(BLOCKHOUND_JVM_FLAG),
                "BlockHound runs only in the blockhound-test JVM (" + BLOCKHOUND_JVM_FLAG + ")");
        // Writing a log line to the console is a blocking write; allowed here so the test checks our code. In
        // production the console appender has the same behaviour as every other WebFlux service in iGOT.
        BlockHound.install(b -> b.allowBlockingCallsInside("ch.qos.logback.classic.Logger", "callAppenders"));

        KeyPairGenerator g = KeyPairGenerator.getInstance("RSA");
        g.initialize(2048);
        keys = g.generateKeyPair();
        RtsApiSettings settings = TestSettings.settings();
        RtsSettings.Jwt jwt = new RtsSettings.Jwt("", Base64.getEncoder().encodeToString(keys.getPublic().getEncoded()),
                "", ISSUER, "", "");
        RtsSettings rts = new RtsSettings(null, null, null, null,
                new RtsSettings.Auth(jwt, Duration.ofSeconds(60), "/rts/ws"), null);
        users = new RequestUserResolver(new JwtIdentityVerifier(rts), settings);

        ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ReactiveHashOperations<String, Object, Object> hash = mock(ReactiveHashOperations.class);
        when(redis.opsForHash()).thenReturn(hash);
        when(hash.increment(anyString(), any(), anyLong())).thenReturn(Mono.just(1L));
        when(redis.expire(anyString(), any(Duration.class))).thenReturn(Mono.just(true));
        rateLimiter = new RateLimiter(redis, settings);

        ProgramView program = ProgramView.of(MAPPER.readTree(PROGRAM_JSON), MAPPER);
        ProgramClient programs = (id, session) -> Mono.just(program);
        QuestionGroupRepositoryImpl repo = FAKE;
        QuestionGroupIndexer indexer = d -> Mono.empty();
        // built here, as Spring builds it at start-up (its one-time seeding / node-id I/O happens off the event loop)
        FakeBatchRepository batches = new FakeBatchRepository(
                (programId, batchId) -> Mono.error(new IllegalStateException("no batch read for a creator")));
        service = new QuestionGroupService(new QuestionGroupValidator(settings), programs, new AccessPolicy(settings),
                repo, indexer, LIBRARY, new IdGenerator(), MAPPER, settings,
                (programId, userToken) -> Mono.error(new IllegalStateException("no coordinator call for a creator")),
                batches, new SourceResolver(programs, batches, repo, id -> Mono.empty(), MAPPER),
                new FakeRtsSessions());

        // warm-up on this (blocking-allowed) thread: first-use class loading is not what this test is about
        run(token(), request()).block(Duration.ofSeconds(10));
    }

    static String token() throws Exception {
        JWTClaimsSet claims = new JWTClaimsSet.Builder().subject("f:kc-1:cc1").claim("name", "CC One")
                .claim("user_roles", List.of("CONTENT_CREATOR")).issuer(ISSUER)
                .expirationTime(new Date(System.currentTimeMillis() + 600_000)).build();
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).type(JOSEObjectType.JWT).build(),
                claims);
        jwt.sign(new RSASSASigner(keys.getPrivate()));
        return jwt.serialize();
    }

    static CreateGroupBody.Request request() {
        return new CreateGroupBody.Request("do_100", "do_300", null, "Design Understanding", "Check-in", List.of(
                new CreateGroupBody.Question("SINGLE", "GRADED", "Which principle?", "https://bucket.example/rts/q.png",
                        List.of(new CreateGroupBody.Option("o1", "Integrity", "https://bucket.example/rts/o1.png"),
                                new CreateGroupBody.Option("o2", "Neutrality", null)),
                        List.of("o1"), null),
                new CreateGroupBody.Question("WORD_CLOUD", null, "One word", null, null, null, 20)));
    }

    /** Token check → rate limit → create, as the controller chains them. */
    static Mono<Map<String, Object>> run(String token, CreateGroupBody.Request request) {
        return users.resolve(token)
                .flatMap((RequestUser user) -> rateLimiter.checkWrite(user.userId())
                        .then(service.create(user, request)));
    }

    @Test
    void readPathDoesNotBlockOnAnEventLoopThread() throws Exception {
        String token = token();
        // create first (fake store keeps nothing to read), then read a stored group
        FAKE.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", "do_g1", null, "T", null, null,
                "ACTIVE", "cc1", java.time.Instant.now(), "cc1", java.time.Instant.now()), List.of(
                new QuestionGroupRepositoryImpl.StoredQuestion(java.util.UUID.randomUUID(), "TEXT", null,
                        "{\"text\":\"Q\"}", 100, "ACTIVE")));
        Map<String, Object> result = Mono.defer(() -> users.resolve(token)
                        .flatMap(u -> service.read(u, "do_100", "do_300", null, "do_g1")))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals(1, result.get("questionCount"));
    }

    @Test
    void blockHoundIsActive() {
        Mono<Integer> blocking = Mono.fromCallable(() -> {
            Thread.sleep(1);
            return 1;
        }).subscribeOn(Schedulers.parallel());
        Throwable e = assertThrows(RuntimeException.class, () -> blocking.block(Duration.ofSeconds(5)));
        assertTrue(e instanceof BlockingOperationError || e.getCause() instanceof BlockingOperationError, e.toString());
    }

    @Test
    void createPathDoesNotBlockOnAnEventLoopThread() throws Exception {
        String token = token();
        Map<String, Object> result = Mono.defer(() -> run(token, request()))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals("do_100", result.get("programId"));
        assertEquals(2, result.get("questionCount"));
        assertEquals(2, ((List<?>) result.get("questions")).size());
    }

    @Test
    void searchPathDoesNotBlockOnAnEventLoopThread() throws Exception {
        String token = token();
        Map<String, Object> result = Mono.defer(() -> users.resolve(token)
                        .flatMap(u -> service.search(u, new com.igot.cb.rtsapi.model.SearchGroupBody.Request("do_100",
                                new com.igot.cb.rtsapi.model.SearchGroupBody.Filters("cc1", null, null), 0, 20))))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals(1L, result.get("totalCount"));
    }

    @Test
    void copyPathDoesNotBlockOnAnEventLoopThread() throws Exception {
        String token = token();
        java.time.Instant t0 = java.time.Instant.parse("2026-12-02T10:00:00.123Z");
        FAKE.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", "do_g3", null, "T", null, null,
                "ACTIVE", "cc1", t0, "cc1", t0), List.of(
                new QuestionGroupRepositoryImpl.StoredQuestion(java.util.UUID.randomUUID(), "SINGLE", "POLL",
                        "{\"text\":\"Q\",\"options\":[{\"id\":\"a\",\"text\":\"A\"},{\"id\":\"b\",\"text\":\"B\"}],"
                                + "\"correctOptionIds\":[]}", null, "ACTIVE")));
        com.igot.cb.rtsapi.model.CopyGroupBody.Request copy = new com.igot.cb.rtsapi.model.CopyGroupBody.Request(
                "do_100", "do_300", "do_g3", new com.igot.cb.rtsapi.model.CopyGroupBody.Target("do_100", "do_300", null),
                null);
        Map<String, Object> result = Mono.defer(() -> users.resolve(token)
                        .flatMap(u -> rateLimiter.checkWrite(u.userId()).then(service.copy(u, copy))))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals("do_g3", result.get("sourceRtsQuestionGroupId"));
        assertEquals(1, result.get("questionCount"));
    }

    @Test
    void ownSearchAndCrossProgramCopyDoNotBlockOnAnEventLoopThread() throws Exception {
        String token = token();
        Map<String, Object> found = Mono.defer(() -> users.resolve(token)
                        .flatMap(u -> service.search(u, new com.igot.cb.rtsapi.model.SearchGroupBody.Request(null,
                                null, 0, 20))))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals(1L, found.get("totalCount"));

        java.time.Instant t0 = java.time.Instant.parse("2026-12-02T10:00:00.123Z");
        FAKE.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", "do_g4", null, "T", null, null,
                "ACTIVE", "cc1", t0, "cc1", t0), List.of(
                new QuestionGroupRepositoryImpl.StoredQuestion(java.util.UUID.randomUUID(), "TEXT", null,
                        "{\"text\":\"Q\"}", 100, "ACTIVE")));
        // the fake content-service answers every program id with the same hierarchy (cc1 is its creator)
        com.igot.cb.rtsapi.model.CopyGroupBody.Request copy = new com.igot.cb.rtsapi.model.CopyGroupBody.Request(
                "do_100", "do_300", "do_g4", new com.igot.cb.rtsapi.model.CopyGroupBody.Target("do_500", "do_300", null),
                null);
        Map<String, Object> copied = Mono.defer(() -> users.resolve(token)
                        .flatMap(u -> rateLimiter.checkWrite(u.userId()).then(service.copy(u, copy))))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals("do_g4", copied.get("sourceRtsQuestionGroupId"));
        assertEquals("do_500", copied.get("programId"));
    }

    @Test
    void updateAndDeletePathsDoNotBlockOnAnEventLoopThread() throws Exception {
        String token = token();
        java.time.Instant t0 = java.time.Instant.parse("2026-12-02T10:00:00.123Z");
        FAKE.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", "do_g2", null, "T", null, null,
                "ACTIVE", "cc1", t0, "cc1", t0), List.of(
                new QuestionGroupRepositoryImpl.StoredQuestion(java.util.UUID.randomUUID(), "TEXT", null,
                        "{\"text\":\"Q\"}", 100, "ACTIVE")));
        com.igot.cb.rtsapi.model.UpdateGroupBody.Request update = new com.igot.cb.rtsapi.model.UpdateGroupBody.Request(
                "do_300", t0.toString(), "T2", null, request().questions());
        Map<String, Object> updated = Mono.defer(() -> users.resolve(token)
                        .flatMap(u -> rateLimiter.checkWrite(u.userId())
                                .then(service.update(u, "do_100", "do_g2", update))))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals(2, updated.get("questionCount"));
        Map<String, Object> deleted = Mono.defer(() -> users.resolve(token)
                        .flatMap(u -> rateLimiter.checkWrite(u.userId())
                                .then(service.delete(u, "do_100", "do_300", "do_g2"))))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals("DELETED", deleted.get("status"));
    }

    @Test
    void patchPathDoesNotBlockOnAnEventLoopThread() throws Exception {
        String token = token();
        java.time.Instant t0 = java.time.Instant.parse("2026-12-02T10:00:00.123Z");
        java.util.UUID q1 = java.util.UUID.randomUUID();
        FAKE.store(new QuestionGroupRepositoryImpl.StoredInteraction("do_100", "do_300", "do_g5", null, "T", null, null,
                "ACTIVE", "cc1", t0, "cc1", t0), List.of(
                new QuestionGroupRepositoryImpl.StoredQuestion(q1, "TEXT", null, "{\"text\":\"Q\"}", 100, "ACTIVE")));
        com.igot.cb.rtsapi.model.PatchGroupBody.Request patch = new com.igot.cb.rtsapi.model.PatchGroupBody.Request(
                "do_300", t0.toString(), "T2", null,
                List.of(new com.igot.cb.rtsapi.model.PatchGroupBody.UpdateQuestion(q1.toString(), "TEXT", null,
                        "Q fixed", null, null, null, 50)),
                request().questions(), null);
        Map<String, Object> patched = Mono.defer(() -> users.resolve(token)
                        .flatMap(u -> rateLimiter.checkWrite(u.userId())
                                .then(service.patch(u, "do_100", "do_g5", patch))))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(10));
        assertEquals(1 + request().questions().size(), patched.get("questionCount"));
    }
}
