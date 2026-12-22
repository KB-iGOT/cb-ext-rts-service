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
        assertEquals(List.of("B"), graded.get("choiceLabels"));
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

    static Question multi(String mode, List<String> correct) {
        return new Question("Q2", "MULTI", mode, "Pick all", List.of(new Option("o1", "One", null),
                new Option("o2", "Two", null)), correct, null);
    }

    @Test
    void gradedMultipleChoiceGroupedAsCorrectAndIncorrect() {
        List<Map<String, Object>> responders = List.of(
                Map.of("userId", "u1", "choice", List.of("o2"), "isCorrect", true),
                Map.of("userId", "u2", "choice", List.of("o1", "o2"), "isCorrect", false));
        Map<String, Object> current = new LinkedHashMap<>();
        Responders.addTo(current, multi("GRADED", List.of("o2")), responders);
        assertEquals(List.of("B"), current.get("correctLabels"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> groups = (List<Map<String, Object>>) current.get("responderGroups");
        assertEquals(List.of("CORRECT", "INCORRECT"), groups.stream().map(g -> g.get("outcome")).toList());
        assertEquals(List.of(1, 1), groups.stream().map(g -> g.get("count")).toList());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> wrong = (List<Map<String, Object>>) groups.get(1).get("respondents");
        assertEquals(List.of("A", "B"), wrong.get(0).get("choiceLabels"));
        assertFalse(current.containsKey("responders"));
        assertEquals(List.of(0, 0), Responders.outcomes(List.of()).stream().map(g -> g.get("count")).toList(),
                "both groups, also when empty");

        Map<String, Object> single = new LinkedHashMap<>();
        Responders.addTo(single, single("GRADED", List.of("o2")), responders);
        assertEquals(List.of("B"), single.get("correctLabels"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> byOption = (List<Map<String, Object>>) single.get("responderGroups");
        assertEquals("o1 false 1, o2 true 2", byOption.get(0).get("optionId") + " " + byOption.get(0).get("correct")
                + " " + byOption.get(0).get("count") + ", " + byOption.get(1).get("optionId") + " "
                + byOption.get(1).get("correct") + " " + byOption.get(1).get("count"),
                "graded single choice: by option, the correct one marked");
    }

    @Test
    void pollsGroupedByOptionOthersOneList() {
        List<Map<String, Object>> responders = List.of(
                Map.of("userId", "u1", "choice", List.of("o2")),
                Map.of("userId", "u2", "words", List.of("seva")));
        Map<String, Object> current = new LinkedHashMap<>();
        Responders.addTo(current, single("POLL", null), responders);
        assertFalse(current.containsKey("correctLabels"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> groups = (List<Map<String, Object>>) current.get("responderGroups");
        assertEquals(List.of("o1", "o2"), groups.stream().map(g -> g.get("optionId")).toList());
        assertEquals(List.of("A", "B"), groups.stream().map(g -> g.get("label")).toList());
        assertEquals(List.of("One", "Two"), groups.stream().map(g -> g.get("text")).toList());
        assertNull(groups.get(0).get("correct"), "poll");
        assertEquals(List.of(0, 1), groups.stream().map(g -> g.get("count")).toList());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> two = (List<Map<String, Object>>) groups.get(1).get("respondents");
        assertEquals(List.of("B"), two.get(0).get("choiceLabels"));
        assertEquals(List.of(), Responders.groups(new Question("Q", "SINGLE", "POLL", "x", null, null, null),
                responders), "no options");
        assertEquals(List.of("B", "o9"), Responders.labels(single("POLL", null), List.of("o2", "o9")),
                "an unknown option keeps its id");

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
