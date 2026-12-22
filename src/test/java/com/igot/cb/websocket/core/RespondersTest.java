package com.igot.cb.websocket.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.store.SessionView.Option;
import com.igot.cb.websocket.store.SessionView.Question;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The PC's "Who responded" data: ANSWER_RECEIVED, the saved responses as a list, grouped by option. */
class RespondersTest {

    static final ObjectMapper MAPPER = new ObjectMapper();

    static Question single(String mode, List<String> correct) {
        return new Question("Q1", "SINGLE", mode, "Pick", List.of(new Option("o1", "One", null),
                new Option("o2", "Two", null)), correct, null);
    }

    @Test
    void answerReceivedHasWhoWhenAndWhat() {
        Map<String, Object> graded = Responders.received("P-1", single("GRADED", List.of("o2")), "u1", "Asha", 10L,
                List.of("o2"), List.of());
        assertEquals("P-1", graded.get("pushId"));
        assertEquals("Q1", graded.get("questionId"));
        assertEquals("u1", graded.get("userId"));
        assertEquals("Asha", graded.get("name"));
        assertEquals(10L, graded.get("answeredOn"));
        assertEquals(List.of("o2"), graded.get("choice"));
        assertEquals(true, graded.get("isCorrect"));
        assertFalse(graded.containsKey("words"));

        Map<String, Object> poll = Responders.received("P-1", single("POLL", null), "u1", "Asha", 10L,
                List.of("o1"), List.of());
        assertTrue(poll.containsKey("isCorrect"));
        assertNull(poll.get("isCorrect"), "poll");

        Question words = new Question("QW", "WORD_CLOUD", "POLL", "Words", null, null, 20);
        Map<String, Object> w = Responders.received("P-2", words, "u1", "Asha", 10L, List.of(), List.of("seva"));
        assertEquals(List.of("seva"), w.get("words"));
        assertFalse(w.containsKey("choice"));

        Question text = new Question("QT", "TEXT", "POLL", "Why?", null, null, 100);
        Map<String, Object> t = Responders.received("P-3", text, "u1", "Asha", 10L, List.of(), List.of());
        assertFalse(t.containsKey("choice") || t.containsKey("words"), "open-ended: who and when only");
    }

    @Test
    void savedResponsesOldestFirstAndUnreadableOnesLeftOut() {
        Map<String, String> saved = new LinkedHashMap<>();
        saved.put("u2", "{\"name\":\"Ravi\",\"answer\":{\"choice\":[\"o1\"]},\"isCorrect\":false,\"answeredOn\":20}");
        saved.put("u1", "{\"name\":\"Asha\",\"answer\":{\"choice\":[\"o2\"]},\"isCorrect\":true,\"answeredOn\":10}");
        saved.put("u3", "{\"answer\":{\"words\":[\"seva\"]}}");
        saved.put("u4", "not json");
        List<Map<String, Object>> list = Responders.fromSaved(MAPPER, saved);
        assertEquals(List.of("u1", "u2", "u3"), list.stream().map(m -> m.get("userId")).toList(),
                "oldest first, no time last");
        assertEquals("Asha", list.get(0).get("name"));
        assertEquals(10L, list.get(0).get("answeredOn"));
        assertEquals(List.of("o2"), list.get(0).get("choice"));
        assertEquals(true, list.get(0).get("isCorrect"));
        assertEquals("u3", list.get(2).get("name"), "no name saved: the user id");
        assertNull(list.get(2).get("answeredOn"));
        assertEquals(List.of("seva"), list.get(2).get("words"));
    }

    @Test
    void choiceQuestionsGroupedByOptionOthersOneList() {
        List<Map<String, Object>> responders = List.of(
                Map.of("userId", "u1", "choice", List.of("o2")),
                Map.of("userId", "u2", "words", List.of("seva")));
        Map<String, Object> current = new LinkedHashMap<>();
        Responders.addTo(current, single("GRADED", List.of("o2")), responders);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> groups = (List<Map<String, Object>>) current.get("responderGroups");
        assertEquals(List.of("o1", "o2"), groups.stream().map(g -> g.get("optionId")).toList());
        assertEquals(List.of("A", "B"), groups.stream().map(g -> g.get("label")).toList());
        assertEquals(List.of("One", "Two"), groups.stream().map(g -> g.get("text")).toList());
        assertEquals(List.of(false, true), groups.stream().map(g -> g.get("correct")).toList());
        assertEquals(List.of(0, 1), groups.stream().map(g -> g.get("count")).toList());
        assertFalse(current.containsKey("responders"));

        List<Map<String, Object>> poll = Responders.groups(single("POLL", null), responders);
        assertNull(poll.get(0).get("correct"), "poll");
        assertEquals(List.of(), Responders.groups(new Question("Q", "SINGLE", "POLL", "x", null, null, null),
                responders), "no options");

        Map<String, Object> other = new LinkedHashMap<>();
        Responders.addTo(other, new Question("QW", "WORD_CLOUD", "POLL", "Words", null, null, 20), responders);
        assertEquals(responders, other.get("responders"));
    }

    @Test
    void labels() {
        assertEquals("A", Responders.label(0));
        assertEquals("Z", Responders.label(25));
        assertEquals("27", Responders.label(26));
    }
}
