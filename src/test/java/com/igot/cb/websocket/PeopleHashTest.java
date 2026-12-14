package com.igot.cb.websocket;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.igot.cb.websocket.store.SessionStore;
import com.igot.cb.websocket.store.SessionView.Participant;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * The people hash (userId -> "{open sockets}|{name}", ~connected): who is connected now, everyone who joined, the
 * cap, and a second tab counted as one learner.
 */
@SpringBootTest
class PeopleHashTest {

    static final Duration T = Duration.ofSeconds(5);

    @BeforeAll
    static void needsRedis() {
        Assumptions.assumeTrue(RedisAvailable.up(), "Redis not running on localhost:6379");
    }

    @Autowired
    SessionStore store;

    @Test
    void joinTabsLeaveAndCap() {
        String code = "P" + UUID.randomUUID().toString().substring(0, 8);
        assertEquals(0L, store.joinedCount(code).block(T));
        assertEquals(0L, store.connected(code).block(T));

        assertEquals(1L, store.join(code, "u1", "Asha | Rao", 2).block(T));
        assertEquals(1L, store.join(code, "u1", "Asha | Rao", 2).block(T), "second tab: still one learner");
        assertEquals(2L, store.join(code, "u2", "Ravi", 2).block(T));
        assertEquals(-1L, store.join(code, "u3", "Meena", 2).block(T), "room full");
        assertEquals(2L, store.joinedCount(code).block(T));

        var left = store.leave(code, "u1").block(T);
        assertEquals(2L, left.connected());
        assertTrue(left.stillConnected(), "the other tab is open");
        left = store.leave(code, "u1").block(T);
        assertEquals(1L, left.connected());
        assertFalse(left.stillConnected());
        left = store.leave(code, "u1").block(T);
        assertEquals(1L, left.connected(), "leaving twice changes nothing");

        List<Participant> people = store.participants(code).block(T);
        assertEquals(2, people.size(), people.toString());
        assertEquals("Asha | Rao", people.get(0).name(), "a name may contain |");
        assertFalse(people.get(0).connected());
        assertTrue(people.get(1).connected());
        assertEquals(2L, store.joinedCount(code).block(T), "a learner who left still counts as joined");

        assertEquals(2L, store.join(code, "u3", "Meena", 2).block(T), "a free place again");
        assertEquals(3L, store.joinedCount(code).block(T));
    }
}
