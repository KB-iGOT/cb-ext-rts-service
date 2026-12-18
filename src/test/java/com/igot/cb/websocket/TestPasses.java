package com.igot.cb.websocket;

import com.igot.cb.websocket.auth.AuthStore;
import java.time.Duration;
import java.util.UUID;

/**
 * Writes a one-time pass to Redis exactly as #14 validate does once its checks pass, so a test socket opens the way
 * every real one does ({@code /ws?pass=...}). For tests of the live session itself; the #14 checks are covered by
 * ValidatePassTest, LiveInteractionConnectControllerTest and RtsSessionServiceTest.
 */
public final class TestPasses {

    private TestPasses() {
    }

    /** A pass for the room of these four ids (roomKey derived from them, as #14 does). */
    public static String forIds(AuthStore store, String programId, String batchId, String sessionId, String groupId,
            String userId, String role, String view) {
        return put(store, new AuthStore.Pass(userId, userId, role, view == null ? AuthStore.DECK : view, programId,
                batchId, sessionId, groupId, null));
    }

    /** A pass for a room named directly by its key (room-level tests that don't need the ids). */
    public static String forRoom(AuthStore store, String roomKey, String userId, String role) {
        return put(store, new AuthStore.Pass(userId, userId, role, AuthStore.DECK, null, null, null, null, roomKey));
    }

    private static String put(AuthStore store, AuthStore.Pass pass) {
        String id = UUID.randomUUID().toString().replace("-", "");
        store.putPass(id, pass, Duration.ofSeconds(60)).block(Duration.ofSeconds(5));
        return id;
    }
}
