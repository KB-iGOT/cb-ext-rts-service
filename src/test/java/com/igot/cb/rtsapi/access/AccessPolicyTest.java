package com.igot.cb.rtsapi.access;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepository.BatchView;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/** Who may manage a batch's interactions: Program Coordinator, and trainers as the program's batchSettings allow. */
class AccessPolicyTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    final AccessPolicy access = new AccessPolicy(TestSettings.settings());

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

    static BatchView batch(String createdBy, Integer status) {
        return new BatchView("do_100", "b1", createdBy, List.of("co1"), status);
    }

    static String forbidden(Executable call) {
        RtsApiException e = assertThrows(RtsApiException.class, call);
        assertEquals("RTS_FORBIDDEN", e.code());
        return e.getMessage();
    }

    @Test
    void programCoordinatorManagesTheBatchesTheyCreated() throws Exception {
        RequestUser pc = new RequestUser("pc1", "PC", List.of("PROGRAM_COORDINATOR"));
        access.requireBatchManager(pc, program(SETTINGS), MEMBERS, batch("pc1", 1));
        access.requireBatchManager(pc, program(null), MEMBERS, batch("pc1", 0)); // no batchSettings needed
        assertEquals("PROGRAM_COORDINATOR", access.requireProgramMember(pc, MEMBERS));
        // as in the portal: not another PC's (or a trainer's) batch
        assertEquals("You can't manage interactions of this batch",
                forbidden(() -> access.requireBatchManager(pc, program(SETTINGS), MEMBERS, batch("pc2", 1))));
        forbidden(() -> access.requireBatchRights(pc, program(null), MEMBERS, batch("nlt1", 1)));
        // unless the program's batchSettings lets PCs manage all batches
        access.requireBatchManager(pc, program("""
                [ { "coordinatorType": "PROGRAM_COORDINATOR", "activities": ["MANAGE_ALL_BATCHES"] } ]
                """), MEMBERS, batch("pc2", 1));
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
    void coTrainersOfABatchAreNotItsOwners() throws Exception {
        // "own" = created by the trainer (course_batch.createdby); being a co-trainer is not enough (to confirm)
        Map<String, String> members = Map.of("co1", "NATIONAL_LEAD_TRAINER");
        forbidden(() -> access.requireBatchManager(trainer("co1"), program(SETTINGS), members, batch("pc1", 1)));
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
    void contentCreatorCheckIsUnchanged() throws Exception {
        ProgramView p = program(null);
        assertTrue(access.isContentCreator(new RequestUser("cc1", "CC", List.of("CONTENT_CREATOR")), p));
        assertFalse(access.isContentCreator(new RequestUser("cc1", "CC", List.of("PROGRAM_COORDINATOR")), p));
        assertFalse(access.isContentCreator(new RequestUser("cc9", "CC", List.of("CONTENT_CREATOR")), p));
    }
}
