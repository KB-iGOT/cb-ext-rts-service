package com.igot.cb.rtsapi.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.FakeBatchRepository;
import com.igot.cb.rtsapi.FakeRtsSessionStore;
import com.igot.cb.rtsapi.FakeRtsSessions;
import com.igot.cb.rtsapi.FakeQuestionGroupRepository;
import com.igot.cb.rtsapi.TestBatches;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.search.QuestionGroupLocator;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredInteraction;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer.GroupDocument;
import com.igot.cb.rtsapi.service.RtsSessionService.Launched;
import com.igot.cb.rtsapi.service.RtsSessionService.Target;
import com.igot.cb.rtsapi.support.IdGenerator;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/** #14 LAUNCH / JOIN: lock once, one launch row per batch session, and who may launch or join. */
class RtsSessionServiceTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final Instant V1 = Instant.parse("2026-12-01T10:00:00Z");
    /** do_100 has sessions do_300 and do_301; NLT manages own batches. */
    static final String PROGRAM = """
            { "identifier": "do_100", "createdBy": "cc1",
              "batchSettings": [ { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] } ],
              "children": [ { "identifier": "do_300", "primaryCategory": "Offline Session" },
                            { "identifier": "do_301", "primaryCategory": "Offline Session" } ] }
            """;

    final FakeQuestionGroupRepository groups = new FakeQuestionGroupRepository();
    /** Programs by id (do_100 set in setUp; tests add others). */
    final Map<String, ProgramView> programs = new HashMap<>();
    /** The library index's answer by group id (QuestionGroupLocator). */
    final Map<String, QuestionGroupLocator.Location> locations = new HashMap<>();
    final FakeRtsSessions launches = new FakeRtsSessions();
    final FakeRtsSessionStore rtsSessionStore = new FakeRtsSessionStore();
    final Map<String, BatchView> batchRows = new HashMap<>();
    final FakeBatchRepository batches = new FakeBatchRepository(
            (p, b) -> Mono.justOrEmpty("do_100".equals(p) ? batchRows.get(b) : null));
    final Map<String, String> members = Map.of("pc1", "PROGRAM_COORDINATOR", "nlt1", "NATIONAL_LEAD_TRAINER");
    final List<GroupDocument> indexed = new ArrayList<>();
    RtsSessionService service;

    @BeforeEach
    void setUp() throws Exception {
        ProgramView program = ProgramView.of(MAPPER.readTree(PROGRAM), MAPPER);
        programs.put("do_100", program);
        ProgramClient programClient = (id, session) -> Mono.justOrEmpty(programs.get(id));
        service = new RtsSessionService(programClient, (p, token) -> Mono.just(members), batches, groups,
                launches, d -> {
                    indexed.add(d);
                    return Mono.empty();
                }, new AccessPolicy(TestSettings.settings()), new IdGenerator(),
                new SourceResolver(programClient, batches, groups, id -> Mono.justOrEmpty(locations.get(id)), MAPPER),
                new SessionSchedule(batches, MAPPER, java.time.Clock.system(Constants.BATCH_ZONE)), rtsSessionStore);
        batchRows.put("b1", TestBatches.running("do_100", "b1", "nlt1", List.of()));
        batchRows.put("b2", TestBatches.running("do_100", "b2", "someone", List.of()));
        batchRows.put("bEnded", TestBatches.ended("do_100", "bEnded", "nlt1", List.of()));
        batchRows.put("bSoon", TestBatches.upcoming("do_100", "bSoon", "nlt1", List.of()));
        group("do_300", "g1", null, "ACTIVE");
    }

    void group(String session, String groupId, String batchId, String status) {
        groups.store(new StoredInteraction("do_100", session, groupId, batchId, "T", null, null, status, "cc1", V1,
                "cc1",
                V1), List.of());
    }

    static RequestUser pc() {
        return new RequestUser("pc1", "PC", List.of("PROGRAM_COORDINATOR"), "tok");
    }

    static RequestUser nlt() {
        return new RequestUser("nlt1", "NLT", List.of("BP_PROGRAM_TRAINER"), "tok");
    }

    static RequestUser learner(String id) {
        return new RequestUser(id, id, List.of("PUBLIC"), "tok");
    }

    static Target target(String batch, String session, String group) {
        return new Target("do_100", batch, session, group);
    }

    static String code(Mono<?> call) {
        try {
            call.block();
        } catch (RtsApiException e) {
            return e.code();
        }
        return "OK";
    }

    String status(String session, String groupId) {
        return groups.findGroup("do_100", session, groupId).map(StoredInteraction::status).block();
    }

    // ── LAUNCH ──────────

    @Test
    void firstLaunchLocksTheGroupAndWritesOneLiveRowWithASixDigitCode() {
        Launched l = service.launch(pc(), target("b1", "do_300", "g1")).block();
        assertEquals("COORDINATOR", l.role());
        assertEquals("LIVE", l.liveStatus());
        assertTrue(l.rtsCode().matches("[0-9]{6}"));
        assertEquals(V1, l.updatedOn(), "the portal compares this with the version it loaded");
        assertEquals("T", l.title());
        assertEquals("LOCKED", status("do_300", "g1"));
        assertEquals("LOCKED", indexed.get(0).status(), "search lists it as locked");
        RtsSessionRepositoryImpl.RtsSessionRecord row = launches.rows.get("do_100|do_300|b1|g1");
        assertEquals("pc1", row.launchedBy());
        assertEquals("do_300", row.sourceSessionId());
    }

    @Test
    void launchingAgainReturnsTheSameLaunch() {
        Launched first = service.launch(pc(), target("b1", "do_300", "g1")).block();
        Launched second = service.launch(nlt(), target("b1", "do_300", "g1")).block();
        assertEquals(first.rtsCode(), second.rtsCode());
        assertEquals(first.launchedOn(), second.launchedOn());
        assertEquals(1, launches.rows.size(), "written to Cassandra once, by the first launch");
        assertEquals(1, indexed.size(), "locked once");
    }

    @Test
    void simultaneousLaunchesOfOneBatchSessionShareOneLaunch() {
        // another pod claims the launch in Redis between this one's lock and its claim
        rtsSessionStore.beforeClaim = () -> rtsSessionStore.launches.putIfAbsent("do_100|do_300|b1|g1",
                new RtsSessionRepositoryImpl.RtsSessionRecord("do_100", "do_300", "b1", "g1", "do_100", "do_300", "111111", "LIVE",
                        "nlt1", V1, null, null));
        Launched l = service.launch(pc(), target("b1", "do_300", "g1")).block();
        assertEquals("111111", l.rtsCode(), "the winner's code, from Redis");
        assertTrue(launches.rows.isEmpty(), "the caller that lost the claim writes nothing to Cassandra");
    }

    @Test
    void theFirstLaunchIsClaimedInRedisForADayWhenTheSessionsDayIsKnown() {
        sessionDay(TestBatches.today().toString());
        service.launch(pc(), target("b1", "do_300", "g1")).block();
        assertEquals(Constants.LAUNCH_KEY_TTL, rtsSessionStore.ttls.get("do_100|do_300|b1|g1"));
        assertEquals("pc1", rtsSessionStore.launches.get("do_100|do_300|b1|g1").launchedBy());
    }

    @Test
    void aFailedCassandraWriteTakesTheClaimBack() {
        launches.beforeInsert = () -> {
            throw new RtsApiException(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "RTS_TRY_AGAIN", "x");
        };
        assertEquals("RTS_TRY_AGAIN", code(service.launch(pc(), target("b1", "do_300", "g1"))));
        assertTrue(rtsSessionStore.launches.isEmpty(), "the next launch starts again");
        launches.beforeInsert = () -> { };
        assertEquals("LIVE", service.launch(pc(), target("b1", "do_300", "g1")).block().liveStatus());
    }

    @Test
    void joinsReadTheLaunchFromCassandraWhenRedisNoLongerHasIt() {
        Target t = target("b1", "do_300", "g1");
        batches.enrolments.add("u1|do_100|b1");
        String rtsCode = service.launch(pc(), t).block().rtsCode();
        rtsSessionStore.launches.clear();
        Launched l = service.join(learner("u1"), t, rtsCode, false).block();
        assertEquals("LIVE", l.liveStatus());
    }

    @Test
    void anEndWithoutALaunchInRedisIsStillRecorded() {
        Target t = target("b1", "do_300", "g1");
        service.launch(pc(), t).block();
        rtsSessionStore.launches.clear();
        assertTrue(service.end(t, "pc1", Instant.now(), "ENDED_BY_COORDINATOR", 2).block());
        assertEquals("ENDED", launches.rows.get("do_100|do_300|b1|g1").liveStatus());
    }

    @Test
    void otherBatchesLaunchTheSameGroupWithTheirOwnRows() {
        service.launch(pc(), target("b1", "do_300", "g1")).block();
        Launched b2 = service.launch(pc(), target("b2", "do_300", "g1")).block();
        assertEquals("LIVE", b2.liveStatus());
        assertEquals(2, launches.rows.size());
        assertEquals(1, indexed.size(), "already LOCKED: not locked or indexed again");
    }

    @Test
    void aReusedGroupIsFoundInItsProgramAndLaunchedUnderTheCurrentSession() {
        // g1's row is under do_300; it is reused in do_301 and launched there with only the current ids
        Launched l = service.launch(pc(), target("b1", "do_301", "g1")).block();
        assertEquals("LIVE", l.liveStatus());
        RtsSessionRepositoryImpl.RtsSessionRecord row = launches.rows.get("do_100|do_301|b1|g1");
        assertEquals("do_300", row.sourceSessionId(), "the session holding the group is recorded");
        assertEquals("do_100", row.sourceProgramId());
        assertEquals("LOCKED", status("do_300", "g1"));
    }

    // ── "Use existing" from another program (SourceResolver) ──────────

    /** gx lives in program do_900, session do_901 (program-level unless batchId is given). */
    void otherProgramGroup(String groupId, String batchId, String status) {
        groups.store(new StoredInteraction("do_900", "do_901", groupId, batchId, "From P1", null, null, status, "cc9",
                V1,
                "cc9", V1), List.of());
    }

    /** do_100's session do_301 lists these sessionResources entries (JSON array). */
    void programLinks(String resourcesJson) throws Exception {
        programs.put("do_100", ProgramView.of(MAPPER.readTree("""
                { "identifier": "do_100", "createdBy": "cc1",
                  "batchSettings": [ { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] } ],
                  "children": [ { "identifier": "do_300", "primaryCategory": "Offline Session" },
                                { "identifier": "do_301", "primaryCategory": "Offline Session",
                                  "sessionResources": %s } ] }
                """.formatted(resourcesJson)), MAPPER));
    }

    /** Batch b1's batch_attributes lists these resources under session do_301 (JSON array). */
    void batchLinks(String resourcesJson) {
        batches.attributes.put("do_100|b1", """
                {"enableQR":false,"sessionDetails_v2":[{"sessionId":"do_300","resources":[]},
                 {"sessionId":"do_301","resources":%s}]}""".formatted(resourcesJson));
    }

    @Test
    void aGroupOfAnotherProgramLinkedInTheProgramIsLaunchedWithItsSourceRecorded() throws Exception {
        otherProgramGroup("gx", null, "ACTIVE");
        programLinks("""
                [{"type":"LiveInteraction","identifier":"gx","sourceProgramId":"do_900","sourceSessionId":"do_901"}]""");
        Launched l = service.launch(pc(), target("b1", "do_301", "gx")).block();
        assertEquals("LIVE", l.liveStatus());
        assertEquals("From P1", l.title());
        RtsSessionRepositoryImpl.RtsSessionRecord row = launches.rows.get("do_100|do_301|b1|gx");
        assertEquals("do_900", row.sourceProgramId(), "where the group lives");
        assertEquals("do_901", row.sourceSessionId());
        assertEquals("LOCKED", groups.findGroup("do_900", "do_901", "gx").map(StoredInteraction::status).block(),
                "locked at its own row, so everywhere");
    }

    @Test
    void aBatchLinkWithoutSourceProgramIdIsFoundThroughTheLibraryIndex() {
        otherProgramGroup("gx", null, "ACTIVE");
        batchLinks("""
                [{"resourceType":"Live Interaction","groupId":"gx","sourceSessionId":"do_901"}]""");
        locations.put("gx", new QuestionGroupLocator.Location("do_900", "do_901"));
        assertEquals("OK", code(service.launch(pc(), target("b1", "do_301", "gx"))));
        assertEquals("do_900", launches.rows.get("do_100|do_301|b1|gx").sourceProgramId());
    }

    @Test
    void eachKeyNameOfTheEntryIsAccepted() {
        otherProgramGroup("gx", null, "ACTIVE");
        locations.put("gx", new QuestionGroupLocator.Location("do_900", "do_901"));
        for (String key : List.of("rtsQuestionGroupId", "groupId", "identifier")) {
            batchLinks("[{\"%s\":\"gx\"}]".formatted(key));
            assertEquals("OK", code(service.join(pc(), target("b1", "do_301", "gx"), null, false)), key);
        }
    }

    @Test
    void aGroupOfAnotherProgramThatTheSessionDoesNotLinkIsNotFound() {
        otherProgramGroup("gx", null, "ACTIVE");
        locations.put("gx", new QuestionGroupLocator.Location("do_900", "do_901"));
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_301", "gx"))),
                "knowing the id is not enough");
        batchLinks("""
                [{"rtsQuestionGroupId":"gx"}]""");
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_300", "gx"))),
                "linked in another session of the batch only");
        assertTrue(launches.rows.isEmpty());
    }

    @Test
    void aLinkedGroupMustBeProgramLevelAndNotDeleted() throws Exception {
        otherProgramGroup("gBatch", "b9", "ACTIVE");
        otherProgramGroup("gDel", null, "DELETED");
        programLinks("""
                [{"identifier":"gBatch","sourceProgramId":"do_900","sourceSessionId":"do_901"},
                 {"identifier":"gDel","sourceProgramId":"do_900","sourceSessionId":"do_901"}]""");
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_301", "gBatch"))),
                "a batch interaction of another program is not reusable");
        assertEquals("RTS_GROUP_DELETED", code(service.launch(pc(), target("b1", "do_301", "gDel"))));
    }

    @Test
    void theIndexMustAgreeWithTheEntrysSession() {
        otherProgramGroup("gx", null, "ACTIVE");
        batchLinks("""
                [{"rtsQuestionGroupId":"gx","sourceSessionId":"do_999"}]""");
        locations.put("gx", new QuestionGroupLocator.Location("do_900", "do_901"));
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_301", "gx"))));
    }

    @Test
    void unreadableOrMissingBatchMetadataIsNoLink() {
        otherProgramGroup("gx", null, "ACTIVE");
        locations.put("gx", new QuestionGroupLocator.Location("do_900", "do_901"));
        batches.attributes.put("do_100|b1", "{not json");
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_301", "gx"))));
        batches.attributes.put("do_100|b1", "{\"sessionDetails_v2\":\"oops\"}");
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_301", "gx"))));
    }

    @Test
    void aLinkedGroupRunsPerBatchAndLearnersJoinAsUsual() {
        otherProgramGroup("gx", null, "ACTIVE");
        batchLinks("""
                [{"rtsQuestionGroupId":"gx","sourceProgramId":"do_900","sourceSessionId":"do_901"}]""");
        Target t = target("b1", "do_301", "gx");
        String rtsCode = service.launch(pc(), t).block().rtsCode();
        batches.enrolments.add("u1|do_100|b1");
        Launched joined = service.join(learner("u1"), t, rtsCode, false).block();
        assertEquals("PARTICIPANT", joined.role());
        assertEquals("From P1", joined.title(), "title read from the source recorded in the launch row");
    }

    @Test
    void aBatchInteractionRunsOnlyInItsOwnSession() {
        group("do_300", "gB1", "b1", "ACTIVE");
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_301", "gB1"))));
        assertEquals("OK", code(service.launch(pc(), target("b1", "do_300", "gB1"))));
    }

    @Test
    void launchAfterTheRunEndedIsRefused() {
        service.launch(pc(), target("b1", "do_300", "g1")).block();
        service.end(target("b1", "do_300", "g1"), "pc1", Instant.now(), "ENDED_BY_COORDINATOR", 3).block();
        assertEquals("RTS_RUN_ENDED", service.launch(pc(), target("b1", "do_300", "g1")).block().liveStatus());
    }

    @Test
    void whoMayLaunch() {
        assertEquals("RTS_FORBIDDEN", code(service.launch(learner("u1"), target("b1", "do_300", "g1"))));
        RequestUser stranger = new RequestUser("x9", "X", List.of("PROGRAM_COORDINATOR"), "tok");
        assertEquals("RTS_FORBIDDEN", code(service.launch(stranger, target("b1", "do_300", "g1"))),
                "a coordinator of another program");
        assertEquals("RTS_FORBIDDEN", code(service.launch(nlt(), target("b2", "do_300", "g1"))),
                "NLT: own batches only");
        assertEquals("OK", code(service.launch(nlt(), target("b1", "do_300", "g1"))));
        assertEquals("OK", code(service.launch(pc(), target("b2", "do_300", "g1"))), "PC: every batch");
        assertTrue(launches.rows.containsKey("do_100|do_300|b2|g1"));
    }

    @Test
    void launchChecksBatchSessionAndGroup() {
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("bX", "do_300", "g1"))));
        assertEquals("RTS_BATCH_CLOSED", code(service.launch(pc(), target("bEnded", "do_300", "g1"))));
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_999", "g1"))), "session");
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_300", "gX"))), "group");
        group("do_300", "gDel", null, "DELETED");
        assertEquals("RTS_GROUP_DELETED", code(service.launch(pc(), target("b1", "do_300", "gDel"))));
        group("do_300", "gB2", "b2", "ACTIVE");
        assertEquals("RTS_NOT_FOUND", code(service.launch(pc(), target("b1", "do_300", "gB2"))),
                "a batch interaction runs only in its own batch");
        assertTrue(launches.rows.isEmpty(), "nothing launched");
    }

    @Test
    void aDeleteThatGetsThereFirstStopsTheLaunch() {
        groups.beforeWrite = () -> group("do_300", "g1", null, "DELETED");
        assertEquals("RTS_GROUP_DELETED", code(service.launch(pc(), target("b1", "do_300", "g1"))));
        assertTrue(launches.rows.isEmpty(), "no launch row for a deleted group");
    }

    @Test
    void aSimultaneousLaunchInAnotherBatchThatLockedFirstIsFine() {
        groups.beforeWrite = () -> group("do_300", "g1", null, "LOCKED");
        assertEquals("LIVE", service.launch(pc(), target("b1", "do_300", "g1")).block().liveStatus());
    }

    // ── JOIN ──────────

    @Test
    void coordinatorsSeeTheStateBeforeAndAfterLaunch() {
        // nlt1 created b1 (MANAGE_OWN_BATCHES): rights on it
        Launched before = service.join(nlt(), target("b1", "do_300", "g1"), null, false).block();
        assertEquals("NOT_STARTED", before.liveStatus());
        assertNull(before.rtsCode());
        assertEquals("T", before.title());
        Launched launched = service.launch(pc(), target("b1", "do_300", "g1")).block();
        Launched deck = service.join(nlt(), target("b1", "do_300", "g1"), null, false).block();
        assertEquals("LIVE", deck.liveStatus());
        assertEquals(launched.rtsCode(), deck.rtsCode());
        Launched stage = service.join(pc(), target("b1", "do_300", "g1"), null, true).block();
        assertEquals(launched.rtsCode(), stage.rtsCode(), "PC: every batch");
    }

    @Test
    void membersWithoutRightsOnTheBatchOnlyWatchInStageViewWithoutTheCode() {
        // b2 was created by someone else: nlt1 (own batches only) has no rights on it
        assertEquals("RTS_FORBIDDEN", code(service.join(nlt(), target("b2", "do_300", "g1"), null, false)),
                "no Deck (the coordinator's controls)");
        Launched before = service.join(nlt(), target("b2", "do_300", "g1"), null, true).block();
        assertEquals("NOT_STARTED", before.liveStatus());
        service.launch(pc(), target("b2", "do_300", "g1")).block();
        Launched watching = service.join(nlt(), target("b2", "do_300", "g1"), null, true).block();
        assertEquals("COORDINATOR", watching.role());
        assertEquals("LIVE", watching.liveStatus());
        assertNull(watching.rtsCode(), "no join code to pass on");
        assertEquals("RTS_FORBIDDEN", code(service.join(nlt(), target("b2", "do_300", "g1"), null, false)));
    }

    @Test
    void aCoTrainerOfTheBatchManagesItWhenTheirTypeIsInBatchSettings() {
        // bCo created by someone else, nlt1 is its co-trainer; NLT has MANAGE_OWN_BATCHES
        batchRows.put("bCo", TestBatches.running("do_100", "bCo", "someone", List.of("nlt1")));
        Launched launched = service.launch(nlt(), target("bCo", "do_300", "g1")).block();
        Launched deck = service.join(nlt(), target("bCo", "do_300", "g1"), null, false).block();
        assertEquals("COORDINATOR", deck.role());
        assertEquals(launched.rtsCode(), deck.rtsCode());
    }

    @Test
    void stageViewIsClosedToCoordinatorsOutsideTheProgram() {
        service.launch(pc(), target("b1", "do_300", "g1")).block();
        // a PC (role in the token) who is not on this program's coordinator list
        RequestUser otherPc = new RequestUser("x9", "X", List.of("PROGRAM_COORDINATOR"), "tok");
        assertEquals("RTS_FORBIDDEN", code(service.join(otherPc, target("b1", "do_300", "g1"), null, true)));
        // a co-trainer of the batch who is not on the program's list: treated as a learner
        batchRows.put("bCo", TestBatches.running("do_100", "bCo", "someone", List.of("co9")));
        RequestUser coTrainer = new RequestUser("co9", "Co", List.of("BP_PROGRAM_TRAINER"), "tok");
        assertEquals("RTS_FORBIDDEN", code(service.join(coTrainer, target("bCo", "do_300", "g1"), null, true)),
                "no Stage View");
        assertEquals("RTS_NOT_ENROLLED", code(service.join(coTrainer, target("bCo", "do_300", "g1"), "123456",
                false)), "learner path: needs enrolment");
        assertEquals("RTS_FORBIDDEN", code(service.launch(coTrainer, target("bCo", "do_300", "g1"))));
    }

    @Test
    void coordinatorJoinChecksTheGroupLikeLaunch() {
        assertEquals("RTS_NOT_FOUND", code(service.join(pc(), target("b1", "do_300", "gX"), null, false)));
        group("do_300", "gDel", null, "DELETED");
        assertEquals("RTS_GROUP_DELETED", code(service.join(pc(), target("b1", "do_300", "gDel"), null, false)));
        group("do_300", "gB2", "b2", "ACTIVE");
        assertEquals("RTS_NOT_FOUND", code(service.join(pc(), target("b1", "do_300", "gB2"), null, false)),
                "a batch interaction of another batch");
        assertEquals("RTS_NOT_FOUND", code(service.join(pc(), target("b2", "do_301", "gB2"), null, false)),
                "a batch interaction of another session");
    }

    @Test
    void joinsReadTheGroupByItsKeyNotTheProgramPartition() {
        Target t = target("b1", "do_300", "g1");
        String rtsCode = service.launch(pc(), t).block().rtsCode();
        batches.enrolments.add("u1|do_100|b1");
        groups.programLookups = 0;
        assertEquals("T", service.join(learner("u1"), t, rtsCode, false).block().title());
        assertEquals("T", service.join(pc(), t, null, false).block().title());
        assertEquals(0, groups.programLookups, "one row by full key, from the launch row's source ids");
    }

    @Test
    void anEditWhileLockingIsLockedAtItsNewVersion() {
        Instant v2 = V1.plusSeconds(60);
        AtomicBoolean once = new AtomicBoolean();
        groups.beforeWrite = () -> {
            if (once.compareAndSet(false, true)) {
                groups.store(new StoredInteraction("do_100", "do_300", "g1", null, "T2", null, null, "ACTIVE", "cc1",
                        V1,
                        "cc1", v2), List.of());
            }
        };
        Launched l = service.launch(pc(), target("b1", "do_300", "g1")).block();
        assertEquals("LIVE", l.liveStatus());
        assertEquals("LOCKED", status("do_300", "g1"));
        assertEquals(v2, l.updatedOn(), "the version that was locked");
    }

    @Test
    void editedAgainWhileLockingIsAConflict() {
        AtomicLong n = new AtomicLong();
        groups.beforeWrite = () -> groups.store(new StoredInteraction("do_100", "do_300", "g1", null, "T", null, null,
                "ACTIVE", "cc1", V1, "cc1", V1.plusSeconds(n.incrementAndGet())), List.of());
        assertEquals("RTS_CONFLICT", code(service.launch(pc(), target("b1", "do_300", "g1"))));
        assertTrue(launches.rows.isEmpty(), "no launch row");
        assertEquals("ACTIVE", status("do_300", "g1"));
    }

    @Test
    void noLaunchOrJoinOutsideTheBatchDates() {
        assertEquals("RTS_BATCH_NOT_STARTED", code(service.launch(pc(), target("bSoon", "do_300", "g1"))));
        assertEquals("RTS_BATCH_NOT_STARTED", code(service.launch(nlt(), target("bSoon", "do_300", "g1"))));
        assertEquals("RTS_BATCH_CLOSED", code(service.launch(nlt(), target("bEnded", "do_300", "g1"))));
        assertTrue(launches.rows.isEmpty(), "no launch row, no code, no QR");
        assertEquals("ACTIVE", groups.findGroup("do_100", "do_300", "g1").block().status(), "not locked either");
        assertEquals("RTS_BATCH_NOT_STARTED", code(service.join(pc(), target("bSoon", "do_300", "g1"), null, false)));
        assertEquals("RTS_BATCH_CLOSED", code(service.join(pc(), target("bEnded", "do_300", "g1"), null, false)));
        batches.enrolments.add("u1|do_100|bSoon");
        batches.enrolments.add("u1|do_100|bEnded");
        assertEquals("RTS_BATCH_NOT_STARTED",
                code(service.join(learner("u1"), target("bSoon", "do_300", "g1"), "123456", false)));
        assertEquals("RTS_BATCH_CLOSED",
                code(service.join(learner("u1"), target("bEnded", "do_300", "g1"), "123456", false)));
    }

    @Test
    void learnersNeedEnrolmentALiveRunAndTheRightCode() {
        Target t = target("b1", "do_300", "g1");
        assertEquals("RTS_NOT_ENROLLED", code(service.join(learner("u1"), t, "123456", false)));
        batches.enrolments.add("u1|do_100|b1");
        assertEquals("RTS_SESSION_NOT_LIVE", code(service.join(learner("u1"), t, "123456", false)));
        String rtsCode = service.launch(pc(), t).block().rtsCode();
        String wrong = rtsCode.equals("000000") ? "000001" : "000000";
        assertEquals("RTS_INVALID_CODE", code(service.join(learner("u1"), t, wrong, false)));
        assertEquals("RTS_FORBIDDEN", code(service.join(learner("u1"), t, rtsCode, true)), "Stage View");
        Launched ok = service.join(learner("u1"), t, rtsCode, false).block();
        assertEquals("PARTICIPANT", ok.role());
        assertNull(ok.rtsCode(), "learners are not given the code back");
        assertNotNull(ok.launchedOn());
        service.end(t, null, Instant.now(), "COORDINATOR_LEFT", 1).block();
        assertEquals("RTS_RUN_ENDED", service.join(learner("u1"), t, rtsCode, false).block().liveStatus());
        assertEquals("RTS_RUN_ENDED", service.join(pc(), t, null, false).block().liveStatus());
    }

    @Test
    void aProgramCoordinatorEnrolledInTheBatchJoinsAsALearnerWhenAsked() {
        Target t = target("b1", "do_300", "g1");
        String rtsCode = service.launch(pc(), t).block().rtsCode();
        assertEquals("RTS_NOT_ENROLLED", code(service.join(pc(), t, null, false, true)),
                "as a learner: the learner checks, enrolment first");
        batches.enrolments.add("pc1|do_100|b1");
        Launched learner = service.join(pc(), t, null, false, true).block();
        assertEquals("PARTICIPANT", learner.role(), "the learner portal");
        assertNull(learner.rtsCode());
        Launched coordinator = service.join(pc(), t, null, false).block();
        assertEquals("COORDINATOR", coordinator.role(), "not asked: the content portal, as before");
        assertEquals(rtsCode, coordinator.rtsCode());
        assertEquals("COORDINATOR", service.join(pc(), t, null, false, false).block().role());
    }

    @Test
    void learnersMayJoinWithoutACodeButStillNeedEnrolmentAndALiveRun() {
        Target t = target("b1", "do_300", "g1");
        assertEquals("RTS_NOT_ENROLLED", code(service.join(learner("u1"), t, null, false)));
        batches.enrolments.add("u1|do_100|b1");
        assertEquals("RTS_SESSION_NOT_LIVE", code(service.join(learner("u1"), t, null, false)));
        service.launch(pc(), t).block();
        Launched ok = service.join(learner("u1"), t, null, false).block();
        assertEquals("PARTICIPANT", ok.role(), "web Join sends no code");
        assertNull(ok.rtsCode());
        assertEquals("RTS_FORBIDDEN", code(service.join(learner("u1"), t, null, true)), "Stage View");
        service.end(t, null, Instant.now(), "COORDINATOR_LEFT", 1).block();
        assertEquals("RTS_RUN_ENDED", service.join(learner("u1"), t, null, false).block().liveStatus());
    }

    @Test
    void endIsRecordedOnce() {
        Target t = target("b1", "do_300", "g1");
        service.launch(pc(), t).block();
        assertTrue(service.end(t, "pc1", Instant.now(), "ENDED_BY_COORDINATOR", 5).block());
        assertFalse(service.end(t, null, Instant.now(), "COORDINATOR_LEFT", 5).block());
        assertEquals("ENDED_BY_COORDINATOR", launches.rows.get("do_100|do_300|b1|g1").endReason());
    }


    // ── Session day and closed runs (200, no pass) ──────────

    /** Batch b1's sessionDetails_v2 gives session do_300 this startDate (raw text). */
    void sessionDay(String startDate) {
        batches.attributes.put("do_100|b1", """
                {"sessionDetails_v2":[{"sessionId":"do_300","startDate":"%s","startTime":"10:00 AM"}]}"""
                .formatted(startDate));
    }

    static String day(LocalDate d) {
        return d.format(Constants.SESSION_DAY_FORMAT);
    }

    @Test
    void aFirstLaunchBeforeTheSessionsDayIsNotStarted() {
        LocalDate tomorrow = TestBatches.today().plusDays(1);
        sessionDay(tomorrow.toString());
        Launched l = service.launch(pc(), target("b1", "do_300", "g1")).block();
        assertEquals("RTS_SESSION_NOT_STARTED", l.liveStatus());
        assertEquals("This live interaction will start on " + day(tomorrow), l.message());
        assertTrue(l.isClosed());
        assertNull(l.rtsCode());
        assertTrue(launches.rows.isEmpty(), "no launch row");
        assertEquals("ACTIVE", status("do_300", "g1"), "not locked");
    }

    @Test
    void aFirstLaunchAfterTheSessionsDayIsExpired() {
        LocalDate yesterday = TestBatches.today().minusDays(1);
        sessionDay(yesterday.toString());
        Launched l = service.launch(pc(), target("b1", "do_300", "g1")).block();
        assertEquals("RTS_SESSION_EXPIRED", l.liveStatus());
        assertEquals("This live interaction was scheduled on " + day(yesterday) + " and can no longer be started",
                l.message());
        assertTrue(launches.rows.isEmpty(), "no launch row");
        assertEquals("ACTIVE", status("do_300", "g1"), "not locked");
    }

    @Test
    void onTheSessionsDayOrWithoutADayTheLaunchGoesAhead() {
        sessionDay(TestBatches.today().toString());
        Launched today = service.launch(pc(), target("b1", "do_300", "g1")).block();
        assertEquals("LIVE", today.liveStatus());
        assertFalse(today.isClosed());
        assertNotNull(today.rtsCode());
        for (String raw : new String[] {"", "15/12/2026"}) {
            batches.attributes.put("do_100|b2", """
                    {"sessionDetails_v2":[{"sessionId":"do_300","startDate":"%s"}]}""".formatted(raw));
            assertEquals("LIVE", service.launch(pc(), target("b2", "do_300", "g1")).block().liveStatus(),
                    "blank or unreadable day: not restricted");
            launches.rows.clear();
            rtsSessionStore.launches.clear();
        }
        batches.attributes.remove("do_100|b2");
        assertEquals("LIVE", service.launch(pc(), target("b2", "do_300", "g1")).block().liveStatus(),
                "no batch_attributes: not restricted");
    }

    @Test
    void aRunStillLiveAfterItsDayIsReturnedAsItIs() {
        Target t = target("b1", "do_300", "g1");
        String rtsCode = service.launch(pc(), t).block().rtsCode();
        sessionDay(TestBatches.today().minusDays(1).toString());
        Launched again = service.launch(pc(), t).block();
        assertEquals("LIVE", again.liveStatus(), "a launch that went past midnight keeps running");
        assertEquals(rtsCode, again.rtsCode());
    }

    @Test
    void anEndedRunSaysTheSessionsDayElseTheDayItEnded() {
        Target t = target("b1", "do_300", "g1");
        batches.enrolments.add("u1|do_100|b1");
        service.launch(pc(), t).block();
        Instant endedOn = Instant.parse("2026-12-15T10:00:00Z");
        service.end(t, "pc1", endedOn, "ENDED_BY_COORDINATOR", 1).block();
        Launched noDay = service.join(learner("u1"), t, null, false).block();
        assertEquals("RTS_RUN_ENDED", noDay.liveStatus());
        assertEquals("This live interaction ended on 15 Dec 2026", noDay.message(), "the day it ended (IST)");
        sessionDay("2026-12-14");
        for (Launched l : List.of(service.join(learner("u1"), t, null, false).block(),
                service.join(pc(), t, null, false).block(), service.launch(pc(), t).block())) {
            assertEquals("RTS_RUN_ENDED", l.liveStatus());
            assertEquals("This live interaction ended on 14 Dec 2026", l.message(), "the session's day");
            assertNull(l.rtsCode());
        }
    }


    @Test
    void anEndedRunWithoutAnyDayHasThePlainMessage() {
        Target t = target("b1", "do_300", "g1");
        rtsSessionStore.launches.put(FakeRtsSessions.key("do_100", "do_300", "b1", "g1"), new RtsSessionRepositoryImpl.RtsSessionRecord(
                "do_100", "do_300", "b1", "g1", null, null, "123456", "ENDED", "pc1", Instant.now(), null, null));
        Launched l = service.launch(pc(), t).block();
        assertEquals("RTS_RUN_ENDED", l.liveStatus());
        assertEquals("This live interaction has ended", l.message());
    }


    @Test
    void aRunThatEndedJustBeforeOurClaimIsReportedEnded() {
        rtsSessionStore.beforeClaim = () -> rtsSessionStore.launches.putIfAbsent(
                FakeRtsSessions.key("do_100", "do_300", "b1", "g1"),
                new RtsSessionRepositoryImpl.RtsSessionRecord("do_100", "do_300", "b1", "g1", null, null, "123456", "ENDED", "pc9",
                        Instant.now(), Instant.parse("2026-12-15T10:00:00Z"), "COORDINATOR_LEFT"));
        Launched l = service.launch(pc(), target("b1", "do_300", "g1")).block();
        assertEquals("RTS_RUN_ENDED", l.liveStatus());
        assertEquals("This live interaction ended on 15 Dec 2026", l.message());
    }

    /** rts_session_link with the Cassandra semantics: insert if absent, end only while LIVE. */
}
