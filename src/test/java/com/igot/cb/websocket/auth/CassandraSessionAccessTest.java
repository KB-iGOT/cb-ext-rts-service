package com.igot.cb.websocket.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.igot.cb.IdentityVerifier.Identity;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.service.RtsSessionService;
import com.igot.cb.rtsapi.service.RtsSessionService.Launched;
import com.igot.cb.websocket.store.RoomKeys;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/** #14 checks as the WebSocket module sees them: a closed run keeps only its status and message. */
class CassandraSessionAccessTest {

    final RtsSessionService launches = mock(RtsSessionService.class);
    final CassandraSessionAccess access = new CassandraSessionAccess(launches, TestSettings.settings());
    final Identity who = new Identity("pc1", "PC");
    final RoomKeys.Ids ids = new RoomKeys.Ids("do_100", "b1", "do_300", "g1");

    @Test
    void aClosedRunKeepsOnlyItsStatusAndMessage() {
        when(launches.launch(any(), any())).thenReturn(Mono.just(new Launched("COORDINATOR",
                "RTS_SESSION_EXPIRED", null, null, null, null, "This live interaction was scheduled on 14 Dec 2026")));
        SessionAccess.Access a = access.check(who, ids, new SessionAccess.Ask("LAUNCH", "DECK", null, "Bearer t"))
                .block();
        assertTrue(a.isClosed());
        assertEquals("RTS_SESSION_EXPIRED", a.liveStatus());
        assertEquals("This live interaction was scheduled on 14 Dec 2026", a.message());
        assertNull(a.role());
        assertNull(a.rtsCode());
    }

    @Test
    void aRunningLaunchIsPassedOnWithItsDetails() {
        Instant on = Instant.parse("2026-12-15T05:00:00Z");
        when(launches.join(any(), any(), any(), anyBoolean(), anyBoolean())).thenReturn(Mono.just(
                new Launched("PARTICIPANT", "LIVE", on, null, null, "")));
        SessionAccess.Access a = access.check(who, ids, new SessionAccess.Ask("JOIN", "DECK", null, "Bearer t"))
                .block();
        org.mockito.Mockito.verify(launches).join(any(), any(), any(), org.mockito.ArgumentMatchers.eq(false),
                org.mockito.ArgumentMatchers.eq(false));
        assertEquals(false, a.isClosed());
        assertEquals("LIVE", a.liveStatus());
        assertEquals(on.toEpochMilli(), a.launchedOn());
        assertNull(a.title(), "empty title is no title");
    }

    @Test
    void joinAsParticipantAsksForTheLearnerChecks() {
        when(launches.join(any(), any(), any(), anyBoolean(), anyBoolean())).thenReturn(Mono.just(
                new Launched("PARTICIPANT", "LIVE", Instant.now(), null, null, "T")));
        SessionAccess.Ask ask = new SessionAccess.Ask("JOIN", "DECK", null, "Bearer t", "PARTICIPANT");
        assertTrue(ask.asLearner());
        assertEquals("PARTICIPANT", access.check(who, ids, ask).block().role());
        org.mockito.Mockito.verify(launches).join(any(), any(), any(), org.mockito.ArgumentMatchers.eq(false),
                org.mockito.ArgumentMatchers.eq(true));
    }
}
