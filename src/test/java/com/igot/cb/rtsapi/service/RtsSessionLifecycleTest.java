package com.igot.cb.rtsapi.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.FakeBatchRepository;
import com.igot.cb.rtsapi.FakeQuestionGroupRepository;
import com.igot.cb.rtsapi.FakeRtsSessionStore;
import com.igot.cb.rtsapi.FakeRtsSessions;
import com.igot.cb.rtsapi.TestBatches;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredInteraction;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer.GroupDocument;
import com.igot.cb.rtsapi.service.RtsSessionService.Launched;
import com.igot.cb.rtsapi.service.RtsSessionService.Target;
import com.igot.cb.rtsapi.support.IdGenerator;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/**
 * One RTS session from start to end, as the UI drives it: the PC launches (group locked, one rts_session_link row and
 * one Redis claim), a learner joins with the code, the PC re-opens it, the run ends once, and after that every caller
 * sees it ended.
 */
class RtsSessionLifecycleTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final Instant V1 = Instant.parse("2026-12-01T10:00:00Z");
    static final String PROGRAM = """
            { "identifier": "do_100", "createdBy": "cc1",
              "batchSettings": [ { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] } ],
              "children": [ { "identifier": "do_300", "primaryCategory": "Offline Session" } ] }
            """;
    static final String KEY = "do_100|do_300|b1|g1";

    final FakeQuestionGroupRepository groups = new FakeQuestionGroupRepository();
    final FakeRtsSessions rtsSessions = new FakeRtsSessions();
    final FakeRtsSessionStore rtsSessionStore = new FakeRtsSessionStore();
    final Map<String, BatchView> batchRows = new HashMap<>();
    final FakeBatchRepository batches = new FakeBatchRepository(
            (p, b) -> Mono.justOrEmpty("do_100".equals(p) ? batchRows.get(b) : null));
    final List<GroupDocument> indexed = new ArrayList<>();
    final Target target = new Target("do_100", "b1", "do_300", "g1");
    RtsSessionService service;

    @BeforeEach
    void setUp() throws Exception {
        ProgramView program = ProgramView.of(MAPPER.readTree(PROGRAM), MAPPER);
        ProgramClient programs = (id, session) -> Mono.justOrEmpty("do_100".equals(id) ? program : null);
        service = new RtsSessionService(programs, (p, token) -> Mono.just(Map.of("pc1", "PROGRAM_COORDINATOR")),
                batches, groups, rtsSessions, d -> {
                    indexed.add(d);
                    return Mono.empty();
                }, new AccessPolicy(TestSettings.settings()), new IdGenerator(),
                new SourceResolver(programs, batches, groups, id -> Mono.empty(), MAPPER),
                new SessionSchedule(batches, MAPPER, Clock.system(Constants.BATCH_ZONE)), rtsSessionStore);
        batchRows.put("b1", TestBatches.running("do_100", "b1", "nlt1", List.of()));
        batches.enrolments.add("u1|do_100|b1");
        groups.store(new StoredInteraction("do_100", "do_300", "g1", null, "Quiz", null, null, "ACTIVE", "cc1", V1,
                "cc1", V1), List.of());
    }

    static RequestUser pc() {
        return new RequestUser("pc1", "PC", List.of("PROGRAM_COORDINATOR"), "tok");
    }

    static RequestUser learner() {
        return new RequestUser("u1", "u1", List.of("PUBLIC"), "tok");
    }

    @Test
    void launchJoinEndAndAfter() {
        Launched launched = service.launch(pc(), target).block();
        assertEquals(Constants.LIVE_STATUS_LIVE, launched.liveStatus());
        assertEquals(6, launched.rtsCode().length());
        assertEquals("LOCKED", groups.findGroup("do_100", "do_300", "g1").block().status(), "locked at launch");
        assertEquals("LOCKED", indexed.get(0).status(), "the library shows it locked");
        RtsSessionRecord row = rtsSessions.rows.get(KEY);
        assertEquals(launched.rtsCode(), row.rtsCode(), "one rts_session_link row with the code");
        assertEquals("pc1", row.launchedBy());

        Launched joined = service.join(learner(), target, launched.rtsCode(), false).block();
        assertEquals("PARTICIPANT", joined.role());
        assertNull(joined.rtsCode(), "learners are not given the code");

        Launched reopened = service.launch(pc(), target).block();
        assertEquals(launched.rtsCode(), reopened.rtsCode(), "launching again returns the same session");
        assertEquals(1, indexed.size(), "locked once");

        assertTrue(service.end(target, "pc1", Instant.now(), "ENDED_BY_COORDINATOR", 1).block());
        assertFalse(service.end(target, null, Instant.now(), "COORDINATOR_LEFT", 1).block(), "ended once");
        assertEquals(Constants.LIVE_STATUS_ENDED, rtsSessions.rows.get(KEY).liveStatus());
        assertEquals("ENDED_BY_COORDINATOR", rtsSessions.rows.get(KEY).endReason());

        assertEquals("RTS_RUN_ENDED", service.launch(pc(), target).block().liveStatus());
        assertEquals("RTS_RUN_ENDED", service.join(learner(), target, launched.rtsCode(), false).block().liveStatus());
    }

    @Test
    void joinFallsBackToCassandraWhenTheRedisClaimIsGone() {
        String code = service.launch(pc(), target).block().rtsCode();
        rtsSessionStore.remove("do_100", "do_300", "b1", "g1").block();
        Launched joined = service.join(learner(), target, code, false).block();
        assertEquals("PARTICIPANT", joined.role(), "read from rts_session_link");
    }
}
