package com.igot.cb.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The Redis layout is a contract between pods (old and new versions share live surveys): these are the exact key
 * strings, and the exact Lua scripts (by SHA-1, as Redis runs them with EVALSHA). Change them only on purpose, with a
 * deploy while no survey is live, and update docs/RTS-Redis-Keys.md.
 */
class RedisKeysTest {

    @Test
    void surveyKeys() {
        String rk = "5G_Z8LzLeMEWP3730RpOxW";
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:room", RedisKeys.room(rk));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:people", RedisKeys.people(rk));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:pcs", RedisKeys.pcs(rk));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:questions", RedisKeys.questions(rk));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:q:bfa3ff50-f554-11f1-9b85-fd3060d6ebb5:resp",
                RedisKeys.responses(rk, "bfa3ff50-f554-11f1-9b85-fd3060d6ebb5"));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:P-1:cnt", RedisKeys.pushCounts(rk, "P-1"));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:P-1:words", RedisKeys.pushWords(rk, "P-1"));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:P-1:texts", RedisKeys.pushTexts(rk, "P-1"));
        assertEquals(List.of("rts:{5G_Z8LzLeMEWP3730RpOxW}:P-2:cnt", "rts:{5G_Z8LzLeMEWP3730RpOxW}:P-2:words",
                "rts:{5G_Z8LzLeMEWP3730RpOxW}:P-2:texts"), RedisKeys.pushKeys(rk, "P-2"));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:out:bfa3ff50", RedisKeys.outbox(rk, "bfa3ff50"));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:out:~end", RedisKeys.outbox(rk, "~end"));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:pending", RedisKeys.pending(rk));
        assertEquals("rts:{5G_Z8LzLeMEWP3730RpOxW}:flushlock", RedisKeys.flushLock(rk));
        assertEquals("rts:room:{5G_Z8LzLeMEWP3730RpOxW}", RedisKeys.channel(rk));
    }

    @Test
    void serviceAndUserKeys() {
        assertEquals("rts:flush", RedisKeys.FLUSH);
        assertEquals("rts:pods", RedisKeys.PODS);
        assertEquals("rts:paused", RedisKeys.PAUSED);
        assertEquals("rts:pod:{local-1-c2425791}:conns", RedisKeys.podConnections("local-1-c2425791"));
        assertEquals("rts:pass:b65829b263b14f3d", RedisKeys.pass("b65829b263b14f3d"));
        assertEquals("rts:resume:Wg97nDO8KtJ5w_iC", RedisKeys.resume("Wg97nDO8KtJ5w_iC"));
        assertEquals("rts:pc:do_1141", RedisKeys.coordinators("do_1141"));
        assertEquals("rts:rl:user:u-1:29953894", RedisKeys.rateLimit("u-1", 29953894L));
        assertEquals("rts:rl:code:u-1:5G_Z8LzLeMEWP3730RpOxW", RedisKeys.wrongCode("u-1", "5G_Z8LzLeMEWP3730RpOxW"));
    }

    /** SHA-1 of each script as it was inline in the Java classes before it moved to src/main/resources/redis. */
    private static final Map<String, String> SHA1 = Map.ofEntries(
            Map.entry("remember-ids", "7c34051cac75dd7e99eca81c214e174711b1f974"),
            Map.entry("start", "11c17f9d80801adeb2abd19379244c62a1d49807"),
            Map.entry("transition", "8c933d07dbf87e0e2b7a81a075cf8a3e4eab5a1e"),
            Map.entry("end", "fa70a8f9a07bb835427992c0e720ec6e704bfc9d"),
            Map.entry("push", "d0674588cd6f2eadec49fae7cbfa524ce5223ac2"),
            Map.entry("close", "f766de68f6208e92eb375e73238d99d8e9933490"),
            Map.entry("mark-closed", "834ed8d2bdfa9863ef804234796eff8029a8fb30"),
            Map.entry("reopen", "f17e904bceb304c0d385b5ba30e7a7a7a2b77edc"),
            Map.entry("mark", "a4b3282f7863b975f15261638aa8b609dc093e9d"),
            Map.entry("submit", "6f46a441ed769039c96e4589d7ddb75fd203879f"),
            Map.entry("join", "62840488a60fbfec7f4e106b36b3bca8c08a4a4b"),
            Map.entry("leave", "e7f1d0e64a096042573052a17cde4c06b5f94c64"),
            Map.entry("take-paused", "8b9bdeb7f1d72c445f250c9b2a093e6e167aefc7"),
            Map.entry("flush-add", "ce82fd5fdf26d1b5d5822601eb0baea5a32c2b62"));

    private static final Map<String, Class<?>> RESULT = Map.ofEntries(
            Map.entry("remember-ids", String.class),
            Map.entry("start", String.class),
            Map.entry("transition", String.class),
            Map.entry("end", String.class),
            Map.entry("push", String.class),
            Map.entry("close", String.class),
            Map.entry("mark-closed", String.class),
            Map.entry("reopen", String.class),
            Map.entry("mark", String.class),
            Map.entry("submit", String.class),
            Map.entry("join", Long.class),
            Map.entry("leave", String.class),
            Map.entry("take-paused", Long.class),
            Map.entry("flush-add", Long.class));

    @Test
    void luaScriptsAreUnchanged() {
        SHA1.forEach((name, sha) -> {
            var script = LuaScripts.load(name, RESULT.get(name));
            assertEquals(sha, script.getSha1(), name + ".lua");
            assertEquals(RESULT.get(name), script.getResultType(), name + ".lua");
        });
        assertEquals(14, SHA1.size());
    }
}
