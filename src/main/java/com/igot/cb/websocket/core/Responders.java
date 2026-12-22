package com.igot.cb.websocket.core;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.websocket.store.SessionView;
import com.igot.cb.websocket.store.SessionView.Question;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The PC's "Who responded" panel: who answered the current question, when and what. Live, one learner at a time
 * (ANSWER_RECEIVED); after a refresh, everyone so far (SESSION_STATE.currentPush): grouped by option for choice
 * questions (responderGroups), one list for word cloud and open-ended (responders). PC's controls only, never Stage
 * View or learners.
 */
final class Responders {

    private static final Logger log = LoggerFactory.getLogger(Responders.class);

    static final String PUSH_ID = "pushId";
    static final String QUESTION_ID = "questionId";
    static final String USER_ID = "userId";
    static final String NAME = "name";
    static final String ANSWERED_ON = "answeredOn";
    static final String CHOICE = "choice";
    static final String WORDS = "words";
    static final String IS_CORRECT = "isCorrect";
    static final String RESPONDER_LIST = "responders";
    static final String RESPONDER_GROUPS = "responderGroups";

    private Responders() {
    }

    /** ANSWER_RECEIVED of one recorded answer: who, when and, as {@link #answer}, what. */
    static Map<String, Object> received(String pushId, Question q, String userId, String name, long answeredOn,
            List<String> choice, List<String> words) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(PUSH_ID, pushId);
        m.put(QUESTION_ID, q.questionId());
        m.put(USER_ID, userId);
        m.put(NAME, name);
        m.put(ANSWERED_ON, answeredOn);
        m.putAll(answer(q.choice() ? choice : null, "WORD_CLOUD".equals(q.type()) ? words : null,
                q.choice() ? q.isCorrect(choice) : null));
        return m;
    }

    /**
     * The answer part of ANSWER_RECEIVED and of each responder: choice (option ids) and isCorrect (graded choice
     * questions; else null), or words. Absent parts are left out; open-ended answers add nothing (their text comes in
     * LIVE_TEXT_ANSWERS).
     */
    static Map<String, Object> answer(List<String> choice, List<String> words, Boolean isCorrect) {
        Map<String, Object> m = new LinkedHashMap<>();
        if (choice != null) {
            m.put(CHOICE, choice);
            m.put(IS_CORRECT, isCorrect);
        }
        if (words != null) {
            m.put(WORDS, words);
        }
        return m;
    }

    /**
     * The saved responses of a question (userId → {name, answer, isCorrect, answeredOn}) as [{userId, name,
     * answeredOn, …answer}], oldest first. A response that can't be read is left out.
     */
    static List<Map<String, Object>> fromSaved(ObjectMapper mapper, Map<String, String> responses) {
        List<Map<String, Object>> list = new ArrayList<>();
        responses.forEach((userId, json) -> {
            try {
                list.add(responder(userId, mapper.readTree(json)));
            } catch (IOException e) {
                log.debug("Response of {} could not be read: {}", userId, e.toString());
            }
        });
        list.sort(Comparator.comparing((Map<String, Object> m) -> (Long) m.get(ANSWERED_ON),
                Comparator.nullsLast(Comparator.naturalOrder())));
        return list;
    }

    private static Map<String, Object> responder(String userId, JsonNode r) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(USER_ID, userId);
        m.put(NAME, r.path(NAME).asText(userId));
        m.put(ANSWERED_ON, r.path(ANSWERED_ON).isNumber() ? r.path(ANSWERED_ON).asLong() : null);
        JsonNode a = r.path("answer");
        m.putAll(answer(a.has(CHOICE) ? texts(a.path(CHOICE)) : null, a.has(WORDS) ? texts(a.path(WORDS)) : null,
                r.path(IS_CORRECT).isBoolean() ? r.path(IS_CORRECT).asBoolean() : null));
        return m;
    }

    private static List<String> texts(JsonNode array) {
        List<String> l = new ArrayList<>();
        array.forEach(n -> l.add(n.asText()));
        return l;
    }

    /** Adds the responders to SESSION_STATE's currentPush: responderGroups (choice questions) or responders. */
    static void addTo(Map<String, Object> currentPush, Question q, List<Map<String, Object>> responders) {
        if (q.choice()) {
            currentPush.put(RESPONDER_GROUPS, groups(q, responders));
        } else {
            currentPush.put(RESPONDER_LIST, responders);
        }
    }

    /**
     * The responders of a choice question grouped by option, as the panel shows them: one group per option in the
     * question's order, also when nobody chose it: {optionId, label (A, B, …), text, correct (graded, else null),
     * count, respondents}. A learner of a multiple choice question is in the group of each option they chose.
     */
    static List<Map<String, Object>> groups(Question q, List<Map<String, Object>> responders) {
        List<Map<String, Object>> groups = new ArrayList<>();
        List<SessionView.Option> options = q.options() == null ? List.of() : q.options();
        for (int i = 0; i < options.size(); i++) {
            SessionView.Option o = options.get(i);
            List<Map<String, Object>> people = responders.stream()
                    .filter(r -> r.get(CHOICE) instanceof List<?> chosen && chosen.contains(o.id()))
                    .toList();
            Map<String, Object> g = new LinkedHashMap<>();
            g.put("optionId", o.id());
            g.put("label", label(i));
            g.put("text", o.text());
            g.put("correct", q.graded() ? q.correctOptionIds().contains(o.id()) : null);
            g.put("count", people.size());
            g.put("respondents", people);
            groups.add(g);
        }
        return groups;
    }

    /** A, B, … for the options in order. */
    static String label(int index) {
        return index < 26 ? String.valueOf((char) ('A' + index)) : String.valueOf(index + 1);
    }
}
