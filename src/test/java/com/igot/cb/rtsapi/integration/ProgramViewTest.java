package com.igot.cb.rtsapi.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

/** Hierarchy shape as content-service returns it for a Blended Program (unit → offline session). */
class ProgramViewTest {

    static final String PROGRAM = """
            { "identifier": "do_100", "status": "Draft", "channel": "org1", "createdBy": "cc1",
              "creatorIDs": ["cc2"],
              "creatorContacts": "[{\\"id\\":\\"cc3\\",\\"name\\":\\"C\\"}]",
              "children": [
                { "identifier": "do_200", "primaryCategory": "Course Unit", "children": [
                    { "identifier": "do_300", "primaryCategory": "Offline Session",
                      "sessionResources": [ { "identifier": "do_A", "type": "LiveInteraction" } ] },
                    { "identifier": "do_301", "primaryCategory": "Offline Session" },
                    { "identifier": "do_302", "primaryCategory": "Offline Session", "contentUploadEnabled": true },
                    { "identifier": "do_303", "primaryCategory": "Offline Session", "contentUploadEnabled": "true" } ] },
                { "identifier": "do_400", "primaryCategory": "Learning Resource" } ] }
            """;

    static ProgramView program() throws Exception {
        ObjectMapper m = new ObjectMapper();
        return ProgramView.of(m.readTree(PROGRAM), m);
    }

    @Test
    void creatorsFromAllThreeFields() throws Exception {
        ProgramView p = program();
        assertTrue(p.isCreator("cc1"));
        assertTrue(p.isCreator("cc2"));
        assertTrue(p.isCreator("cc3"), "creatorContacts is a JSON string");
        assertFalse(p.isCreator("someone"));
        assertFalse(p.isCreator(null));
        assertEquals("org1", p.channel());
    }

    @Test
    void creatorContactsAsArrayOrBroken() throws Exception {
        ObjectMapper m = new ObjectMapper();
        assertTrue(ProgramView.of(m.readTree("{\"creatorContacts\":[{\"id\":\"x\"}]}"), m).isCreator("x"));
        assertFalse(ProgramView.of(m.readTree("{\"creatorContacts\":\"not json\"}"), m).isCreator("x"));
    }

    @Test
    void findsNestedOfflineSessionWithResourceCount() throws Exception {
        ProgramView p = program();
        assertEquals(1, p.findOfflineSession("do_300").orElseThrow().resourceCount());
        assertEquals(0, p.findOfflineSession("do_301").orElseThrow().resourceCount());
    }

    @Test
    void contentUploadEnabledIsReadPerSession() throws Exception {
        ProgramView p = program();
        assertFalse(p.findOfflineSession("do_300").orElseThrow().contentUploadEnabled(), "not set");
        assertTrue(p.findOfflineSession("do_302").orElseThrow().contentUploadEnabled());
        assertTrue(p.findOfflineSession("do_303").orElseThrow().contentUploadEnabled(), "as a string");
    }

    @Test
    void otherCategoriesAndUnknownIdsAreNotSessions() throws Exception {
        ProgramView p = program();
        assertTrue(p.findOfflineSession("do_200").isEmpty(), "course unit");
        assertTrue(p.findOfflineSession("do_400").isEmpty(), "learning resource");
        assertTrue(p.findOfflineSession("do_100").isEmpty(), "the program itself");
        assertTrue(p.findOfflineSession("do_999").isEmpty());
    }

    @Test
    void retired() throws Exception {
        ObjectMapper m = new ObjectMapper();
        assertTrue(ProgramView.of(m.readTree("{\"status\":\"Retired\"}"), m).isRetired());
        assertFalse(program().isRetired());
    }

    @Test
    void batchSettingsAreReadPerTrainerType() throws Exception {
        ObjectMapper m = new ObjectMapper();
        ProgramView p = ProgramView.of(m.readTree("""
                { "identifier": "do_100", "batchSettings": [
                    { "coordinatorType": "NATIONAL_LEAD_TRAINER", "activities": ["MANAGE_OWN_BATCHES"] },
                    { "coordinatorType": "state_lead_trainer", "activities": ["manage_all_batches", "MANAGE_OWN_BATCHES"] },
                    { "activities": ["MANAGE_ALL_BATCHES"] } ] }
                """), m);
        assertTrue(p.hasBatchSettings());
        assertEquals(java.util.Set.of("MANAGE_OWN_BATCHES"), p.batchActivities("NATIONAL_LEAD_TRAINER"));
        assertEquals(java.util.Set.of("MANAGE_ALL_BATCHES", "MANAGE_OWN_BATCHES"), p.batchActivities("STATE_LEAD_TRAINER"),
                "type and activities are matched in upper case");
        assertTrue(p.batchActivities("STATE_MASTER_TRAINER").isEmpty(), "not listed = nothing");
        assertTrue(p.batchActivities(null).isEmpty());

        assertFalse(program().hasBatchSettings(), "no batchSettings field");
        assertTrue(program().batchActivities("NATIONAL_LEAD_TRAINER").isEmpty());
        ProgramView empty = ProgramView.of(m.readTree("{\"identifier\": \"do_1\", \"batchSettings\": []}"), m);
        assertTrue(empty.hasBatchSettings(), "an empty list is set (and grants nothing)");
        assertTrue(empty.batchActivities("NATIONAL_LEAD_TRAINER").isEmpty());
    }
}
