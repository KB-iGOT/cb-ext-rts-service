package com.igot.cb.rtsapi.support;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.support.SessionResources.SessionResourceLink;
import org.junit.jupiter.api.Test;

/** Resource entries of a session (program sessionResources, batch sessionDetails_v2[].resources). */
class SessionResourcesTest {

    static final ObjectMapper MAPPER = new ObjectMapper();

    static JsonNode json(String s) throws Exception {
        return MAPPER.readTree(s);
    }

    @Test
    void findsTheEntryUnderAnyOfItsKeyNamesWithItsSource() throws Exception {
        JsonNode resources = json("""
                [ {"type":"Html","identifier":"do_html"},
                  {"rtsQuestionGroupId":"g1","sourceProgramId":"P1","sourceSessionId":"S1"},
                  {"groupId":"g2","sourceSessionId":"S2"},
                  {"identifier":"g3"} ]""");
        assertEquals(new SessionResourceLink("P1", "S1"), SessionResources.find(resources, "g1").orElseThrow());
        assertTrue(SessionResources.find(resources, "g1").orElseThrow().hasSource());
        SessionResourceLink g2 = SessionResources.find(resources, "g2").orElseThrow();
        assertNull(g2.sourceProgramId());
        assertEquals("S2", g2.sourceSessionId());
        assertFalse(g2.hasSource());
        assertEquals(new SessionResourceLink(null, null), SessionResources.find(resources, "g3").orElseThrow());
        assertTrue(SessionResources.find(resources, "g9").isEmpty());
    }

    @Test
    void blankOrNonTextSourcesCountAsMissing() throws Exception {
        SessionResourceLink l = SessionResources.find(json("""
                [{"rtsQuestionGroupId":"g1","sourceProgramId":"  ","sourceSessionId":42}]"""), "g1").orElseThrow();
        assertEquals(new SessionResourceLink(null, null), l);
    }

    @Test
    void anythingButAnArrayHasNoEntries() throws Exception {
        assertTrue(SessionResources.find(null, "g1").isEmpty());
        assertTrue(SessionResources.find(json("{\"rtsQuestionGroupId\":\"g1\"}"), "g1").isEmpty());
        assertTrue(SessionResources.find(json("[{\"rtsQuestionGroupId\":\"g1\"}]"), null).isEmpty());
    }

    @Test
    void onlyTheFirstEntriesAreLookedAt() throws Exception {
        StringBuilder b = new StringBuilder("[");
        for (int i = 0; i < Constants.MAX_METADATA_ENTRIES; i++) {
            b.append("{\"identifier\":\"x").append(i).append("\"},");
        }
        b.append("{\"identifier\":\"late\"}]");
        assertTrue(SessionResources.find(json(b.toString()), "late").isEmpty());
        assertTrue(SessionResources.find(json(b.toString()), "x0").isPresent());
    }

    @Test
    void aBatchEntryIsFoundUnderItsSession() throws Exception {
        JsonNode attrs = json("""
                {"enableQR":false,"sessionDetails_v2":[
                  {"sessionId":"S1","resources":[{"rtsQuestionGroupId":"g1"}]},
                  {"sessionId":"S2","resources":[{"rtsQuestionGroupId":"g2","sourceProgramId":"P9","sourceSessionId":"S9"}]}]}""");
        assertEquals(new SessionResourceLink("P9", "S9"), SessionResources.findInBatch(attrs, "S2",
                "g2").orElseThrow());
        assertTrue(SessionResources.findInBatch(attrs, "S1", "g2").isEmpty(), "linked in another session only");
        assertTrue(SessionResources.findInBatch(attrs, "S3", "g1").isEmpty());
        assertTrue(SessionResources.findInBatch(json("{}"), "S1", "g1").isEmpty());
        assertTrue(SessionResources.findInBatch(json("{\"sessionDetails_v2\":\"x\"}"), "S1", "g1").isEmpty());
        assertTrue(SessionResources.findInBatch(null, "S1", "g1").isEmpty());
    }
}
