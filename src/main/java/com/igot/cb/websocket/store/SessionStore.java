package com.igot.cb.websocket.store;

import com.igot.cb.websocket.common.RtsError;
import com.igot.cb.websocket.store.SessionView.Delivery;
import com.igot.cb.websocket.store.SessionView.PushResult;
import com.igot.cb.websocket.store.SessionView.PushView;
import com.igot.cb.websocket.store.SessionView.Question;
import com.igot.cb.websocket.store.SessionView.StartResult;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import reactor.core.publisher.Mono;

/**
 * Live state of every room, keyed by roomKey, in Redis: shared by all pods (any pod serves anyone, state survives a
 * pod restart). Every change is atomic per room. Mono.empty() = "condition not met, nothing changed".
 */
public interface SessionStore {

    Mono<SessionView> view(String code);

    /** Keeps the room's program, batch, session and group ids on the room (first socket wins; for Kafka events). */
    Mono<Void> rememberIds(String code, RoomKeys.Ids ids);

    /**
     * WAITING -> LIVE (roomId = roomKey). created=false if it was already running. Errors with {@link RtsError}
     * NOT_LIVE if the room has ENDED: a room never starts again (Run again is a copy with a new roomKey).
     */
    Mono<StartResult> start(String code, String coordinatorId);

    /** LIVE -> PAUSED (PC network lost). */
    Mono<SessionView> pause(String code, long now);

    /** PAUSED -> LIVE (PC back). */
    Mono<SessionView> resume(String code);

    /** WAITING/LIVE/PAUSED -> ENDED; returns the state just before. Empty if it had already ended. */
    Mono<SessionView> end(String code);

    /**
     * Errors with {@link RtsError} NOT_LIVE unless LIVE. Closes answers on the previous question (its id in the
     * result, for its Kafka event) and marks this question OPEN.
     */
    Mono<PushResult> push(String code, Question question, Long endsAt, long now);

    /**
     * Closes answers on a question: OPEN -> CLOSING, so only one pod (the first STOP, the timer STOP from the PC's
     * screen, the next question or the end) sends its Kafka event. pushId: the request must be for the current push
     * (null: any, used when the next question or the end closes it). true = closed here, false = already closed.
     * Errors with {@link RtsError} NOT_CURRENT_QUESTION.
     */
    Mono<Boolean> close(String code, String pushId, String questionId);

    /** CLOSING -> CLOSED once Kafka has the event (only if nobody re-opened it meanwhile). */
    Mono<Void> markClosed(String code, String questionId);

    /** Re-opens answers on the current push (RESUME_ANSWERS). Empty if pushId is not current or the room ended. */
    Mono<PushView> reopen(String code, String pushId, String questionId, Long endsAt);

    /**
     * Sets "shown" or "revealed" on the current question (questionId: its id, so the mark is kept in its history too).
     * False if pushId is no longer current. The caller already has the view, so nothing is read back.
     */
    Mono<Boolean> mark(String code, String pushId, String questionId, String field);

    /** As {@link #mark}, or with on false clears the mark (HIDE_RESULTS: "shown" back to not shown). */
    Mono<Boolean> mark(String code, String pushId, String questionId, String field, boolean on);

    /**
     * RECORDED, ALREADY_ANSWERED (this learner answered this question, in any push), ANSWERS_STOPPED (closed, or
     * later than endsAt + grace), NOT_CURRENT_QUESTION or NO_ACTIVE_QUESTION. response: the JSON kept for the
     * question's Kafka event ({answer, isCorrect, answeredOn, name}). text (TEXT questions) is also kept with the
     * learner's name so a PC who reconnects sees the answers again.
     */
    Mono<String> submit(String code, String pushId, String questionId, String userId, String name,
            List<String> choice, List<String> words, String text, String response, long now, long graceMs);

    /** Free-text answers to pushId, oldest first. */
    Mono<List<SessionView.TextAnswer>> textAnswers(String code, String pushId);

    /** Whether this learner already answered this question (any push of it). */
    Mono<Boolean> hasAnswered(String code, String questionId, String userId);

    Mono<Long> answered(String code, String pushId);

    /** choice: total + counts per option id; word cloud: total + top words; text: total. */
    Mono<Map<String, Object>> results(String code, PushView push);

    /** userId -> response JSON of every learner who answered the question (for its Kafka event). */
    Mono<Map<String, String>> responses(String code, String questionId);

    /** type, mode, pushSeq, pushedOn of a question pushed in this room. */
    Mono<Map<String, String>> questionMeta(String code, String questionId);

    /**
     * Every question pushed in the room so far, oldest push first, with its status and the results of its latest push
     * (SessionView.AskedQuestion): what a PC needs after a refresh to show the questions already asked.
     */
    Mono<List<SessionView.AskedQuestion>> askedQuestions(String code);

    /** Adds a learner socket and remembers the learner's name. Returns distinct learners connected, or -1 when full. */
    Mono<Long> join(String code, String userId, String name, int max);

    /** Every learner who joined the room, by name, with whether they are connected now (the PC's list). */
    Mono<List<SessionView.Participant>> participants(String code);

    /** Learners who joined the room at any time (joinedCount of the end event). */
    Mono<Long> joinedCount(String code);

    /** Removes a learner socket. stillConnected: the learner has another socket (second tab, or reconnected). */
    Mono<SessionView.Left> leave(String code, String userId);

    Mono<Long> connected(String code);

    /** A PC (DECK) socket connected / disconnected (any pod). Return: PC sockets connected now. Not Stage View. */
    Mono<Long> pcJoin(String code, String connId);

    Mono<Long> pcLeave(String code, String connId);

    Mono<Long> pcCount(String code);

    /** Each pod adds what it wrote for a push; the PC's pod reads the total. */
    Mono<Void> addDelivery(String code, String pushId, long delivered, Collection<String> failedUserIds);

    Mono<Delivery> delivery(String code, String pushId);
}
