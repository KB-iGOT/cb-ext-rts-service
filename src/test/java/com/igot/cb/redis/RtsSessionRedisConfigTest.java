package com.igot.cb.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;

/** The service's Redis connection is built from rts.session.redis.*; building it does not connect. */
class RtsSessionRedisConfigTest {

    private final RtsSessionRedisConfig config = new RtsSessionRedisConfig();

    @Test
    void usesHostPortAndTimeout() {
        LettuceConnectionFactory factory = config.redisConnectionFactory("redis-host", 6380, "", Duration.ofMillis(200));
        assertEquals("redis-host", factory.getStandaloneConfiguration().getHostName());
        assertEquals(6380, factory.getStandaloneConfiguration().getPort());
        assertEquals(Duration.ofMillis(200), factory.getClientConfiguration().getCommandTimeout());
        assertTrue(factory.getStandaloneConfiguration().getPassword().toOptional().isEmpty());
    }

    @Test
    void setsPasswordWhenGiven() {
        LettuceConnectionFactory factory = config.redisConnectionFactory("h", 1, "secret", Duration.ofSeconds(1));
        assertEquals("secret", new String(factory.getStandaloneConfiguration().getPassword().get()));
    }
}
