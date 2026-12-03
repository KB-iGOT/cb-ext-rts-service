package com.igot.cb.websocket.store;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

/**
 * The live room of one question group in one batch session (Tech Design 4.4): roomKey = the first 22 characters of
 * base64url(SHA-256(programId|batchId|sessionId|groupId)). rts-api (#14 validate) computes it and puts it in the
 * pass; every Redis key of the room carries it as the hash tag {roomKey}. The 6-digit join code is never used here:
 * codes repeat across batches. A re-run is a copy of the group with a new groupId, so it gets a new roomKey.
 */
public final class RoomKeys {

    public static final int LENGTH = 22;

    private RoomKeys() {
    }

    /** Null when any id is missing. */
    public static String of(String programId, String batchId, String sessionId, String groupId) {
        if (blank(programId) || blank(batchId) || blank(sessionId) || blank(groupId)) {
            return null;
        }
        try {
            byte[] h = MessageDigest.getInstance("SHA-256").digest(
                    (programId + "|" + batchId + "|" + sessionId + "|" + groupId).getBytes(StandardCharsets.UTF_8));
            return Base64.getUrlEncoder().withoutPadding().encodeToString(h).substring(0, LENGTH);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }

    /** The ids of a room, carried by the pass and kept on the room in Redis (for the Kafka events). */
    public record Ids(String programId, String batchId, String sessionId, String groupId) {

        public String roomKey() {
            return RoomKeys.of(programId, batchId, sessionId, groupId);
        }

        /** Kafka key of the room's events: one room's events stay on one partition, in order. */
        public String kafkaKey() {
            return programId + "|" + batchId + "|" + sessionId + "|" + groupId;
        }

        public boolean complete() {
            return roomKey() != null;
        }
    }
}
