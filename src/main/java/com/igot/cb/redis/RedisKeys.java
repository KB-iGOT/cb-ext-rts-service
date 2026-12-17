package com.igot.cb.redis;

import java.util.List;

/**
 * Every Redis key of the service, in one place (docs/RTS-Redis-Keys.md describes what each holds and which event
 * writes it). Per-survey keys carry the hash tag {rk} (rk = roomKey), so one survey's keys stay on one Redis Cluster
 * slot and a Lua script can change several of them at once. Changing any string here changes the data layout: pods of
 * the old and the new version then no longer share a live survey (deploy only while no survey is live).
 */
public final class RedisKeys {

    private RedisKeys() {
    }

    // ---------------------------------------------------------------- one survey (room)

    /** hash: status, roomId, coordinatorId, pausedAt, pushCount, the current push and the run's four ids. */
    public static String room(String rk) {
        return survey(rk) + "room";
    }

    /** hash: learner userId -> "{open sockets}|{name}", and ~connected. */
    public static String people(String rk) {
        return survey(rk) + "people";
    }

    /** set: socket ids of the PC's controls (not Stage View). */
    public static String pcs(String rk) {
        return survey(rk) + "pcs";
    }

    /** hash: {questionId}:{attr} of every question pushed (state, type, mode, pushSeq, pushedOn, pushId, q, …). */
    public static String questions(String rk) {
        return survey(rk) + "questions";
    }

    /** hash: userId -> response JSON {name, answer, isCorrect, answeredOn} of one question (any push). */
    public static String responses(String rk, String questionId) {
        return survey(rk) + "q:" + questionId + ":resp";
    }

    /** hash: total, c:{optionId} (answers); dlv, f:{userId} (delivery) of one push. */
    public static String pushCounts(String rk, String pushId) {
        return push(rk, pushId, "cnt");
    }

    /** zset: word -> count of one push (word cloud). */
    public static String pushWords(String rk, String pushId) {
        return push(rk, pushId, "words");
    }

    /** list: open-ended answers {userId, name, text} of one push, oldest first. */
    public static String pushTexts(String rk, String pushId) {
        return push(rk, pushId, "texts");
    }

    /** All keys of one push (they expire together after the survey ends). */
    public static List<String> pushKeys(String rk, String pushId) {
        return List.of(pushCounts(rk, pushId), pushWords(rk, pushId), pushTexts(rk, pushId));
    }

    /** string: one queued Kafka event (member = questionId, or ~end for RTS_SESSION_ENDED). */
    public static String outbox(String rk, String member) {
        return survey(rk) + "out:" + member;
    }

    /** zset: queued Kafka events of the survey, member -> queued at (send order). */
    public static String pending(String rk) {
        return survey(rk) + "pending";
    }

    /** string: one pod sends a survey's queued events at a time. */
    public static String flushLock(String rk) {
        return survey(rk) + "flushlock";
    }

    /** Pub/sub channel of the survey's events (not stored). */
    public static String channel(String rk) {
        return "rts:room:{" + rk + "}";
    }

    /**
     * string: the launch of one interaction in one batch session, as JSON (RtsSessionStoreImpl). Written once by SET NX at
     * the first LAUNCH (the caller that gets true writes rts_session_link), ended once; lives until the session's day
     * is over.
     */
    public static String launch(String rk) {
        return survey(rk) + "launch";
    }

    /**
     * hash: status (ACTIVE, LOCKED, DELETED) and version (updated_on, epoch ms) of one live interaction (question
     * group), changed only by redis/interaction-status.lua, before the matching plain write to rts_question_group.
     */
    public static String interactionStatus(String groupId) {
        return "rts:interaction:" + groupId;
    }

    // ---------------------------------------------------------------- service-wide

    /** zset: roomKey -> oldest unsent Kafka event (every pod's retry loop). */
    public static final String FLUSH = "rts:flush";

    /** zset: pod instance id -> last heartbeat (ms). */
    public static final String PODS = "rts:pods";

    /** zset: roomKey -> pausedAt (ms) while the survey is PAUSED. */
    public static final String PAUSED = "rts:paused";

    /** hash: connId -> socket {code, userId, name, coordinator, stage} of each socket on that pod. */
    public static String podConnections(String podId) {
        return "rts:pod:{" + podId + "}:conns";
    }

    // ---------------------------------------------------------------- users and tokens

    /** string: one-time join pass written by #14 validate. */
    public static String pass(String id) {
        return "rts:pass:" + id;
    }

    /** string: a coordinator's resume token. */
    public static String resume(String token) {
        return "rts:resume:" + token;
    }

    /**
     * string: content JSON in the common content cache Redis, keyed by the content id alone. Written by content-service
     * (and cleared by the publish job); RTS only reads it.
     */
    public static String content(String contentId) {
        return contentId;
    }

    /** string: a program's coordinators from cb-ext (cache). */
    public static String coordinators(String programId) {
        return "rts:pc:" + programId;
    }

    /** hash: one user's call counts in one rate-limit window (a field per limit). */
    public static String rateLimit(String userId, long window) {
        return "rts:rl:user:" + userId + ":" + window;
    }

    /** string: wrong join codes of one user for one survey (lockout). */
    public static String wrongCode(String userId, String rk) {
        return "rts:rl:code:" + userId + ":" + rk;
    }

    private static String survey(String rk) {
        return "rts:{" + rk + "}:";
    }

    private static String push(String rk, String pushId, String suffix) {
        return survey(rk) + pushId + ":" + suffix;
    }
}
