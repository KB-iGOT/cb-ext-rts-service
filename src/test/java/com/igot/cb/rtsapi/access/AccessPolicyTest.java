package com.igot.cb.rtsapi.access;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/** Who may manage a batch's interactions: Program Coordinator, and trainers as the program's batchSettings allow. */
class AccessPolicyTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    /** Today for these tests: 7 Dec 2026, 10:00 IST. */
    static final Clock TODAY = Clock.fixed(Instant.parse("2026-12-07T04:30:00Z"), Constants.BATCH_ZONE);
    final AccessPolicy access = new AccessPolicy(TestSettings.settings(), TODAY);

    /** pc1 = Program Coordinator; nlt1 / slt1 / smt1 = trainers on the program. */
    static final Map<String, String> MEMBERS = Map.of("pc1", "PROGRAM_COORDINATOR", "nlt1", "NATIONAL_LEAD_TRAINER",
            "slt1", "STATE_LEAD_TRAINER", "smt1", "STATE_MASTER_TRAINER");

    /** NLT: own batches; SLT: all batches; SMT: not listed. */
    static ProgramView program(String batchSettings) throws Exception {
        return ProgramView.of(MAPPER.readTree("{\"identifier\": \"do_100\", \"createdBy\": \"cc1\""
                + (batchSettings == null ? "" : ", \"batchSettings\": " + batchSettings) + "}"), MAPPER);
    }

    static final String SETTINGS = """
            [ { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] },
              { "coordinatorType": "STATE_LEAD_TRAINER", "activities": ["MANAGE_ALL_BATCHES"] } ]
            """;

    static RequestUser trainer(String id) {
        return new RequestUser(id, id, List.of("BP_PROGRAM_TRAINER"));
    }

    /** state: 0 = starts after today, 1 = running today, 2 = ended before today. */
    static BatchView batch(String createdBy, int state) {
        LocalDate today = LocalDate.of(2026, 12, 7);
        return switch (state) {
            case 0 -> dated(createdBy, today.plusDays(1), today.plusDays(5));
            case 2 -> dated(createdBy, today.minusDays(5), today.minusDays(1));
            default -> dated(createdBy, today.minusDays(1), today.plusDays(1));
        };
    }

    static BatchView dated(String createdBy, LocalDate start, LocalDate end) {
        return new BatchView("do_100", "b1", createdBy, List.of("co1"), start, end);
    }

    static String forbidden(Executable call) {
        RtsApiException e = assertThrows(RtsApiException.class, call);
        assertEquals("RTS_FORBIDDEN", e.code());
        return e.getMessage();
    }

    @Test
    void programCoordinatorManagesEveryBatchWithoutBatchSettings() throws Exception {
        RequestUser pc = new RequestUser("pc1", "PC", List.of("PROGRAM_COORDINATOR"));
        assertEquals("PROGRAM_COORDINATOR", access.requireProgramMember(pc, MEMBERS));
        access.requireBatchManager(pc, program(SETTINGS), MEMBERS, batch("pc1", 1)); // their own
        access.requireBatchManager(pc, program(SETTINGS), MEMBERS, batch("pc2", 1)); // another PC's
        access.requireBatchManager(pc, program(null), MEMBERS, batch("nlt1", 0)); // a trainer's; no batchSettings
        access.requireBatchManager(pc, program("[]"), MEMBERS, batch("nlt1", 1));
        // batchSettings don't narrow it either: a PROGRAM_COORDINATOR entry is ignored
        access.requireBatchManager(pc, program("""
                [ { "coordinatorType": "PROGRAM_COORDINATOR", "activities": ["MANAGE_OWN_BATCHES"] } ]
                """), MEMBERS, batch("pc2", 1));
        // still a member of this program only
        forbidden(() -> access.requireBatchManager(pc, program(SETTINGS), Map.of("pc2", "PROGRAM_COORDINATOR"),
                batch("pc1", 1)));
    }

    @Test
    void trainersFollowTheProgramsBatchSettings() throws Exception {
        ProgramView p = program(SETTINGS);
        access.requireBatchManager(trainer("nlt1"), p, MEMBERS, batch("nlt1", 1)); // own batch
        assertEquals("You can't manage interactions of this batch",
                forbidden(() -> access.requireBatchManager(trainer("nlt1"), p, MEMBERS, batch("pc1", 1))),
                "MANAGE_OWN_BATCHES: not their batch");
        access.requireBatchManager(trainer("slt1"), p, MEMBERS, batch("pc1", 1)); // MANAGE_ALL_BATCHES
        forbidden(() -> access.requireBatchManager(trainer("smt1"), p, MEMBERS, batch("smt1", 1))); // not listed
    }

    @Test
    void aCoTrainerOfTheBatchCountsAsOwnWhenTheirTypeIsInBatchSettings() throws Exception {
        // "own" = created the batch OR listed as its co-trainer (course_batch.mentors), since 8 Dec
        Map<String, String> members = Map.of("co1", "NATIONAL_LEAD_TRAINER");
        access.requireBatchManager(trainer("co1"), program(SETTINGS), members, batch("pc1", 1));
        assertEquals(AccessPolicy.BatchAccess.MANAGER,
                access.batchAccess(trainer("co1"), program(SETTINGS), members, batch("pc1", 1)));
    }

    @Test
    void aCoTrainerIsNothingWithoutProgramMembershipOrBatchSettings() throws Exception {
        // co-trainer of the batch but not on the program's coordinator list: a learner
        assertEquals(AccessPolicy.BatchAccess.NONE,
                access.batchAccess(trainer("co1"), program(SETTINGS), MEMBERS, batch("pc1", 1)));
        // on the program, but their type is not in batchSettings: member only (Stage View, no controls)
        Map<String, String> smt = Map.of("co1", "STATE_MASTER_TRAINER");
        assertEquals(AccessPolicy.BatchAccess.MEMBER,
                access.batchAccess(trainer("co1"), program(SETTINGS), smt, batch("pc1", 1)));
        forbidden(() -> access.requireBatchManager(trainer("co1"), program(SETTINGS), smt, batch("pc1", 1)));
    }

    @Test
    void batchAccessInOneCall() throws Exception {
        RequestUser pc = new RequestUser("pc1", "PC", List.of("PROGRAM_COORDINATOR"));
        // a PC needs no program read: null program is fine
        assertFalse(access.needsProgram(pc, MEMBERS));
        assertEquals(AccessPolicy.BatchAccess.MANAGER, access.batchAccess(pc, null, MEMBERS, batch("x", 1)));
        // a PC of another program is not a member here
        assertEquals(AccessPolicy.BatchAccess.NONE,
                access.batchAccess(pc, null, Map.of("pc2", "PROGRAM_COORDINATOR"), batch("x", 1)));
        // trainers need the program (batchSettings)
        assertTrue(access.needsProgram(trainer("nlt1"), MEMBERS));
        assertFalse(access.needsProgram(trainer("other"), MEMBERS), "non-members need no program read");
        assertEquals(AccessPolicy.BatchAccess.MEMBER,
                access.batchAccess(trainer("nlt1"), program(SETTINGS), MEMBERS, batch("pc1", 1)));
        assertEquals(AccessPolicy.BatchAccess.MANAGER,
                access.batchAccess(trainer("slt1"), program(SETTINGS), MEMBERS, batch("pc1", 1)));
    }

    @Test
    void aProgramWithoutOrWithEmptyBatchSettingsGivesTrainersNothing() throws Exception {
        forbidden(() -> access.requireBatchManager(trainer("slt1"), program(null), MEMBERS, batch("slt1", 1)));
        forbidden(() -> access.requireBatchManager(trainer("slt1"), program("[]"), MEMBERS, batch("slt1", 1)));
    }

    @Test
    void theTokenRoleAndTheProgramMembershipAreBothNeeded() throws Exception {
        ProgramView p = program(SETTINGS);
        // active coordinator on the program, but no coordinator role in the token
        assertEquals("Only a coordinator or trainer of this program can do this", forbidden(() ->
                access.requireBatchManager(new RequestUser("pc1", "PC", List.of("PUBLIC")), p, MEMBERS, batch("pc1", 1))));
        // coordinator role in the token, but not on this program
        forbidden(() -> access.requireBatchManager(trainer("other"), p, MEMBERS, batch("other", 1)));
        forbidden(() -> access.requireProgramMember(trainer("other"), Map.of()));
        // a content creator is not a coordinator
        forbidden(() -> access.requireProgramMember(new RequestUser("cc1", "CC", List.of("CONTENT_CREATOR")), MEMBERS));
    }

    @Test
    void anEndedBatchIsClosedForEveryone() throws Exception {
        RequestUser pc = new RequestUser("pc1", "PC", List.of("PROGRAM_COORDINATOR"));
        RtsApiException e = assertThrows(RtsApiException.class,
                () -> access.requireBatchManager(pc, program(SETTINGS), MEMBERS, batch("pc1", 2)));
        assertEquals("RTS_BATCH_CLOSED", e.code());
        assertEquals(409, e.status().value());
        // not allowed at all: 403 comes first, so nothing is said about the batch
        forbidden(() -> access.requireBatchManager(trainer("smt1"), program(SETTINGS), MEMBERS, batch("smt1", 2)));
    }

    @Test
    void interactionsCanBePreparedBeforeTheBatchStarts() throws Exception {
        RequestUser pc = new RequestUser("pc1", "PC", List.of("PROGRAM_COORDINATOR"));
        access.requireBatchManager(pc, program(SETTINGS), MEMBERS, batch("pc1", 0));
        access.requireBatchManager(pc, program(SETTINGS), MEMBERS, dated("pc1", null, null));
    }

    @Test
    void liveOnlyFromTheFirstToTheLastDay() {
        LocalDate today = LocalDate.of(2026, 12, 7);
        access.requireBatchRunning(dated("x", today, today.plusDays(3)));
        access.requireBatchRunning(dated("x", today.minusDays(3), today));
        access.requireBatchRunning(dated("x", today, today));
        access.requireBatchRunning(dated("x", null, null));
        RtsApiException early = assertThrows(RtsApiException.class, () -> access.requireBatchRunning(batch("x", 0)));
        assertEquals("RTS_BATCH_NOT_STARTED", early.code());
        assertEquals(409, early.status().value());
        RtsApiException late = assertThrows(RtsApiException.class, () -> access.requireBatchRunning(batch("x", 2)));
        assertEquals("RTS_BATCH_CLOSED", late.code());
        // 23:59 IST on 6 Dec is still 6 Dec: the day is taken in IST, not UTC
        AccessPolicy lateEvening = new AccessPolicy(TestSettings.settings(),
                Clock.fixed(Instant.parse("2026-12-06T18:29:00Z"), ZoneOffset.UTC));
        assertThrows(RtsApiException.class, () -> lateEvening.requireBatchRunning(dated("x", today, today)));
        AccessPolicy afterMidnight = new AccessPolicy(TestSettings.settings(),
                Clock.fixed(Instant.parse("2026-12-06T18:31:00Z"), ZoneOffset.UTC));
        afterMidnight.requireBatchRunning(dated("x", today, today));
    }

    @Test
    void contentCreatorCheckIsUnchanged() throws Exception {
        ProgramView p = program(null);
        assertTrue(access.isContentCreator(new RequestUser("cc1", "CC", List.of("CONTENT_CREATOR")), p));
        assertFalse(access.isContentCreator(new RequestUser("cc1", "CC", List.of("PROGRAM_COORDINATOR")), p));
        assertFalse(access.isContentCreator(new RequestUser("cc9", "CC", List.of("CONTENT_CREATOR")), p));
    }
}
