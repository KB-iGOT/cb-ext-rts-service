package com.igot.cb.redis;

import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/** The content cache Redis gets its own connection; building it does not connect (Lettuce connects on first use). */
class ContentCacheTest {

    @Test
    void buildsItsOwnTemplateWithAndWithoutPassword() {
        ContentCache open = new ContentCache("127.0.0.1", 1, "", Duration.ofMillis(200));
        assertNotNull(open.template());
        open.destroy();
        ContentCache secured = new ContentCache("127.0.0.1", 1, "secret", Duration.ofMillis(200));
        assertNotNull(secured.template());
        secured.destroy();
    }
}
