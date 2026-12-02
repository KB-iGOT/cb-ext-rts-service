package com.igot.cb.rtsapi.search;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.igot.cb.rtsapi.TestSettings;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ElasticsearchQuestionGroupIndexerTest {

    static QuestionGroupIndexer.GroupDocument doc() {
        Instant now = Instant.parse("2026-12-01T10:00:00.123Z");
        return new QuestionGroupIndexer.GroupDocument("do_1", "do_100", "do_300", null, "Title", "Desc", "ACTIVE",
                "cc1", now, now);
    }

    @Test
    void documentHasExactlyTheMappedFields() {
        Map<String, Object> src = ElasticsearchQuestionGroupIndexer.source(doc());
        // the index is dynamic: strict, so any other field would make the write fail
        assertEquals(Set.of("groupId", "programId", "sessionId", "batchId", "title", "description", "status",
                "createdBy", "createdOn", "updatedOn"), src.keySet());
        assertEquals("2026-12-01T10:00:00.123Z", src.get("createdOn"));
    }

    @Test
    void unreachableElasticsearchDoesNotFailTheCall() {
        // base URL http://localhost:1 (nothing listens), 0 retries
        new ElasticsearchQuestionGroupIndexer(TestSettings.settings()).index(doc()).block(Duration.ofSeconds(10));
    }
}
