package com.igot.cb.rtsapi.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/** A program read plus, only when the program lists it in childNodes, the read of one session. */
class ContentReadTest {

    static final ObjectMapper MAPPER = new ObjectMapper();

    final List<String> sessionReads = new ArrayList<>();

    static JsonNode json(String text) {
        try {
            return MAPPER.readTree(text);
        } catch (Exception e) {
            throw new IllegalArgumentException(e);
        }
    }

    ContentReader reader(String program, String session) {
        return new ContentReader() {
            public Mono<JsonNode> readProgramContent(String programId) {
                return Mono.just(json(program));
            }

            public Mono<JsonNode> readSessionContent(String sessionId) {
                sessionReads.add(sessionId);
                return session == null ? Mono.empty() : Mono.just(json(session));
            }
        };
    }

    static final String PROGRAM = """
            {"identifier": "do_p1", "status": "Live", "childNodes": ["do_u1", "do_s1"]}
            """;
    static final String SESSION = """
            {"identifier": "do_s1", "status": "Live", "primaryCategory": "Offline Session",
             "sessionResources": [{"identifier": "do_r1"}, {"identifier": "do_r2"}]}
            """;

    @Test
    void aListedSessionIsReadAndPutUnderTheProgram() {
        ProgramView view = ContentRead.readProgram(reader(PROGRAM, SESSION), MAPPER, "do_p1", "do_s1").block();

        assertEquals(List.of("do_s1"), sessionReads);
        assertEquals(Optional.of(new ProgramView.Session("do_s1", 2)), view.findOfflineSession("do_s1"));
    }

    @Test
    void withoutASessionIdOnlyTheProgramIsRead() {
        ProgramView view = ContentRead.readProgram(reader(PROGRAM, SESSION), MAPPER, "do_p1", null).block();

        assertTrue(sessionReads.isEmpty());
        assertTrue(view.findOfflineSession("do_s1").isEmpty());
    }

    @Test
    void aSessionTheProgramDoesNotListIsNotRead() {
        ProgramView view = ContentRead.readProgram(reader(PROGRAM, SESSION), MAPPER, "do_p1", "do_other").block();

        assertTrue(sessionReads.isEmpty(), "another program's session is never read");
        assertTrue(view.findOfflineSession("do_other").isEmpty());
    }

    @Test
    void aSessionThatCannotBeFoundGivesTheProgramAlone() {
        ProgramView view = ContentRead.readProgram(reader(PROGRAM, null), MAPPER, "do_p1", "do_s1").block();

        assertEquals(List.of("do_s1"), sessionReads);
        assertTrue(view.findOfflineSession("do_s1").isEmpty());
    }

    @Test
    void childNodesMissingOrNotAListMeansNoSession() {
        assertFalse(ContentRead.isSessionInProgram(json("{\"identifier\": \"do_p1\"}"), "do_s1"));
        assertFalse(ContentRead.isSessionInProgram(json("{\"childNodes\": \"do_s1\"}"), "do_s1"));
        assertFalse(ContentRead.isSessionInProgram(json("{\"childNodes\": []}"), "do_s1"));
        assertTrue(ContentRead.isSessionInProgram(json(PROGRAM), "do_s1"));
    }
}
