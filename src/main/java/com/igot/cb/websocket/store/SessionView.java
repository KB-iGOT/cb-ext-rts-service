package com.igot.cb.websocket.store;

import com.igot.cb.websocket.core.Frames;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/**
 * State of one live room as read from the {@link SessionStore} (Redis), keyed by roomKey. Immutable snapshots: the
 * store is the truth; pods only hold sockets. roomId = roomKey (kept in every frame for existing clients). ids: the
 * room's program, batch, session and group (from the first pass that joined it), for the Kafka events.
 */
public record SessionView(String code, String roomId, Status status, String coordinatorId, long pausedAt,
        int pushCount, PushView current, RoomKeys.Ids ids) {

    public enum Status { WAITING, LIVE, PAUSED, ENDED }

    static SessionView waiting(String code, RoomKeys.Ids ids) {
        return new SessionView(code, code, Status.WAITING, null, 0, 0, null, ids);
    }

    public boolean running() {
        return status == Status.LIVE || status == Status.PAUSED;
    }

    /** One answer option, as returned by the deck API (#13): ids such as o1, o2 are used end to end. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Option(String id, String text, String imageUrl) {
    }

    /**
     * A question as pushed by the PC, exactly as the deck API returns it (snapshot kept with the push). mode GRADED
     * (correctOptionIds set) or POLL; TEXT and WORD_CLOUD are always POLL. maxChars: TEXT per answer, WORD_CLOUD per
     * word.
     */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Question(String questionId, String type, String mode, String text, List<Option> options,
            List<String> correctOptionIds, Integer maxChars) {

        public boolean choice() {
            return "SINGLE".equals(type) || "MULTI".equals(type);
        }

        public boolean graded() {
            return "GRADED".equals(mode) && correctOptionIds != null && !correctOptionIds.isEmpty();
        }

        public List<String> optionIds() {
            return options == null ? List.of() : options.stream().map(Option::id).toList();
        }

        /** GRADED: the chosen ids are exactly the correct ones (MULTI = exact match). Otherwise null. */
        public Boolean isCorrect(List<String> choice) {
            if (!graded() || choice == null) {
                return null;
            }
            return new HashSet<>(choice).equals(new HashSet<>(correctOptionIds));
        }
    }

    /** The current question of a survey and its controls. */
    public record PushView(String pushId, Question question, boolean open, Long endsAt, boolean shown,
            boolean revealed) {

        /** What learners see: never the correct answer. */
        public Map<String, Object> forLearners() {
            Question q = question;
            return Frames.map("pushId", pushId, "questionId", q.questionId(), "type", q.type(), "mode", q.mode(),
                    "text", q.text(), "options", q.choice() ? q.options() : null,
                    "maxChars", q.choice() ? null : q.maxChars(),
                    "answersOpen", open, "endsAt", endsAt);
        }

        public Map<String, Object> forCoordinator() {
            Map<String, Object> m = forLearners();
            m.put("correctOptionIds", question.correctOptionIds() == null ? List.of() : question.correctOptionIds());
            m.put("resultsShown", shown);
            m.put("answerRevealed", revealed);
            return m;
        }
    }

    public record StartResult(SessionView view, boolean created) {
    }

    /**
     * closedPushId / closedQuestionId: the previous question whose answers this push closed (null if none was open).
     * pushSeq: how many times this question has been pushed in the room (1, or 2+ after Prev).
     */
    public record PushResult(String roomId, PushView push, String closedPushId, String closedQuestionId,
            int pushSeq) {
    }

    public record Delivery(long delivered, List<String> failedUserIds) {
    }

    /** After a learner socket closed: distinct learners connected, and whether this learner still has a socket. */
    public record Left(long connected, boolean stillConnected) {
    }

    /** A learner who has joined the survey (for the PC's list): connected now or not. */
    public record Participant(String userId, String name, boolean connected) {
    }

    /**
     * A question already pushed in the room, for the PC's SESSION_STATE after a refresh / reconnect (so the deck can
     * show which questions were asked and their results). status: OPEN or CLOSED. pushSeq: times pushed (2+ after
     * Prev); lastPushId: its latest push. answeredCount: learners who answered it (any push). resultsShown /
     * answerRevealed: of its latest push. results: counts of its latest push, as RESULTS_SHOWN carries them (null for
     * a question pushed before the room recorded them).
     */
    public record AskedQuestion(String questionId, String type, String mode, String status, int pushSeq,
            Long pushedOn, String lastPushId, long answeredCount, boolean resultsShown, boolean answerRevealed,
            Map<String, Object> results) {
    }

    /** A free-text answer to the current question, as the PC sees it live (LIVE_TEXT_ANSWERS). */
    public record TextAnswer(String userId, String name, String text) {
    }
}
