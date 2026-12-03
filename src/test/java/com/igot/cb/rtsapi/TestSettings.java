package com.igot.cb.rtsapi;

import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** rtsapi.* settings with the same values as application.properties, for tests without Spring. */
public final class TestSettings {

    private TestSettings() {
    }

    public static RtsApiSettings settings() {
        return settings(60);
    }

    public static RtsApiSettings settings(int writesPerMinute) {
        return settings(writesPerMinute, List.of());
    }

    /** imagePrefixes: rtsapi.images.allowed-url-prefixes (empty = any https URL). */
    public static RtsApiSettings settings(int writesPerMinute, List<String> imagePrefixes) {
        return new RtsApiSettings("user_roles", List.of("CONTENT_CREATOR"), false,
                new RtsApiSettings.Cassandra(List.of("localhost:9042"), "datacenter1", "sunbird_courses", "", "",
                        Duration.ofSeconds(2)),
                new RtsApiSettings.ContentService("http://localhost:1", "/content/v3/hierarchy/{id}?mode=edit",
                        Duration.ofSeconds(1), 1 << 20),
                new RtsApiSettings.Elasticsearch("http://localhost:1", "rts_question_group", "", "",
                        Duration.ofSeconds(1), 0),
                new RtsApiSettings.Limits(200, 1000, 10, 1000, 2, 8, 500, Map.of("TEXT", 100, "WORD_CLOUD", 20), 3,
                        65536, 10),
                new RtsApiSettings.RateLimit(writesPerMinute),
                new RtsApiSettings.Images(imagePrefixes, 2048));
    }
}
