package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.cassandra.CassandraOperation.TableRecord;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** The rows #1 Create writes: questions first, group last, all in one insertRecords call (one logged batch). */
class CassandraQuestionGroupRepositoryTest {

    @Test
    void createWritesQuestionsAndGroupInOneBatch() {
        List<List<TableRecord>> calls = new ArrayList<>();
        CassandraOperation cassandra = new CassandraOperation() {
            public Mono<Void> insertRecord(String k, String t, Map<String, Object> r) {
                throw new AssertionError("not used");
            }

            public Mono<Void> insertRecords(List<TableRecord> records) {
                calls.add(records);
                return Mono.empty();
            }

            public Flux<Map<String, Object>> getRecordsByProperties(String k, String t, Map<String, Object> p,
                    List<String> f, Integer l) {
                throw new AssertionError("not used");
            }

            public Mono<Map<String, Object>> updateRecord(String k, String t, Map<String, Object> u,
                    Map<String, Object> c) {
                throw new AssertionError("not used");
            }

            public Mono<Void> deleteRecord(String k, String t, Map<String, Object> c) {
                throw new AssertionError("not used");
            }
        };
        CassandraQuestionGroupRepository repo = new CassandraQuestionGroupRepository(cassandra,
                TestSettings.settings());
        Instant now = Instant.parse("2026-12-02T10:00:00Z");
        UUID q1 = UUID.randomUUID();
        UUID q2 = UUID.randomUUID();
        repo.create(new QuestionGroupRepository.GroupRow("do_100", "do_300", "do_g1", null, "Title", null, null,
                "ACTIVE", "cc1", now), List.of(
                        new QuestionGroupRepository.QuestionRow(q1, "SINGLE", "GRADED", "{\"text\":\"Q1\"}", null),
                        new QuestionGroupRepository.QuestionRow(q2, "TEXT", null, "{\"text\":\"Q2\"}", 100)))
                .block(Duration.ofSeconds(5));

        assertEquals(1, calls.size(), "one batch");
        List<TableRecord> rows = calls.get(0);
        assertEquals(3, rows.size());
        assertEquals("rts_question", rows.get(0).table());
        assertEquals("rts_question", rows.get(1).table());
        assertEquals("rts_question_group", rows.get(2).table(), "group row last");
        rows.forEach(r -> assertEquals("sunbird_courses", r.keyspace()));

        Map<String, Object> q = rows.get(1).values();
        assertEquals("do_100", q.get("program_id"));
        assertEquals("do_g1", q.get("group_id"));
        assertEquals(q2, q.get("question_id"));
        assertEquals(100, q.get("max_chars"));
        assertNull(q.get("mode"));

        Map<String, Object> g = rows.get(2).values();
        assertEquals(List.of("program_id", "session_id", "group_id", "batch_id", "title", "description",
                "source_group_id", "status", "created_by", "created_on", "updated_by", "updated_on"),
                new ArrayList<>(g.keySet()));
        assertEquals("do_300", g.get("session_id"));
        assertNull(g.get("batch_id"));
        assertEquals(now, g.get("created_on"));
        assertEquals(now, g.get("updated_on"));
        assertTrue(g.get("created_by").equals("cc1") && g.get("updated_by").equals("cc1"));
    }
}
