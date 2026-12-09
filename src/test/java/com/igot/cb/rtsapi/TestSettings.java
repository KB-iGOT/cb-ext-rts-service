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

    /** Image domains allowed in tests (bucket.example is the domain the tests use). */
    public static final List<String> IMAGE_DOMAINS = List.of("bucket.example", "karmayogibharat.net",
            "igotkarmayogi.gov.in", "storage.googleapis.com");

    public static RtsApiSettings settings(int writesPerMinute) {
        return settings(writesPerMinute, IMAGE_DOMAINS);
    }

    /** The default test settings with another rtsapi.timestamp-format. */
    public static RtsApiSettings withTimestampFormat(String format) {
        RtsApiSettings s = settings();
        return new RtsApiSettings(s.roleClaim(), s.contentCreatorRoles(), s.allowDemoIdentity(), s.cassandra(),
                s.contentService(), s.elasticsearch(), s.limits(), s.rateLimit(), s.images(), format, s.search());
    }

    /** imageDomains: rtsapi.images.allowed-domains (empty = no image URL allowed). */
    public static RtsApiSettings settings(int writesPerMinute, List<String> imageDomains) {
        return new RtsApiSettings("user_roles", List.of("CONTENT_CREATOR"), false,
                new RtsApiSettings.Cassandra(List.of("localhost:9042"), "datacenter1", "sunbird_courses", "", "",
                        Duration.ofSeconds(2), null),
                new RtsApiSettings.ContentService("http://localhost:1", "/content/v3/hierarchy/{id}?mode=edit",
                        Duration.ofSeconds(1), 1 << 20),
                new RtsApiSettings.Elasticsearch("http://localhost:1", "rts_question_group", "", "",
                        Duration.ofSeconds(1), 0),
                new RtsApiSettings.Limits(200, 1000, 10, 1000, 2, 8, 500, Map.of("TEXT", 100, "WORD_CLOUD", 20), 3,
                        65536, 10),
                new RtsApiSettings.RateLimit(writesPerMinute),
                new RtsApiSettings.Images(imageDomains, 2048), null, null);
    }
}
