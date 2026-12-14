package com.igot.cb.redis;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import org.springframework.data.redis.core.script.RedisScript;

/**
 * The Lua scripts in src/main/resources/redis/{name}.lua. Each file is read once, when its class loads, into a plain
 * string script: Redis then runs it by its SHA-1 (EVALSHA) exactly as before, and nothing checks the file again on
 * each call (a file-backed script source would, on the hot path of every answer).
 */
public final class LuaScripts {

    private LuaScripts() {
    }

    public static <T> RedisScript<T> load(String name, Class<T> resultType) {
        String path = "/redis/" + name + ".lua";
        try (InputStream in = LuaScripts.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("Lua script missing on the classpath: " + path);
            }
            return RedisScript.of(new String(in.readAllBytes(), StandardCharsets.UTF_8), resultType);
        } catch (IOException e) {
            throw new UncheckedIOException("Lua script not readable: " + path, e);
        }
    }
}
