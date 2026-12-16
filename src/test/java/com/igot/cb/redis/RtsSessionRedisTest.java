package com.igot.cb.redis;

import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/** The RTS session Redis gets its own connection; building it does not connect (Lettuce connects on first use). */
class RtsSessionRedisTest {

    @Test
    void buildsItsOwnTemplateWithAndWithoutPassword() {
        RtsSessionRedis open = new RtsSessionRedis("127.0.0.1", 1, "", Duration.ofMillis(200));
        assertNotNull(open.template());
        open.destroy();
        RtsSessionRedis secured = new RtsSessionRedis("127.0.0.1", 1, "secret", Duration.ofMillis(200));
        assertNotNull(secured.template());
        secured.destroy();
    }
}
