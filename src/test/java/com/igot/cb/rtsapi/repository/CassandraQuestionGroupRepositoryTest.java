package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

            public Mono<Void> updateAndInsertRecords(List<CassandraOperation.TableUpdate> u, List<TableRecord> i) {
                throw new AssertionError("not used");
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

    /** A CassandraOperation that records each read and answers from canned rows. */
    static final class ReadingCassandra implements CassandraOperation {
        final List<String> tables = new ArrayList<>();
        final List<Map<String, Object>> keys = new ArrayList<>();
        final List<List<String>> fields = new ArrayList<>();
        final Map<String, List<Map<String, Object>>> rows = new java.util.HashMap<>();
        final List<List<CassandraOperation.TableUpdate>> batchUpdates = new ArrayList<>();
        final List<List<TableRecord>> batchInserts = new ArrayList<>();
        final List<CassandraOperation.TableUpdate> singleUpdates = new ArrayList<>();

        public Mono<Void> insertRecord(String k, String t, Map<String, Object> r) {
            throw new AssertionError("not used");
        }

        public Mono<Void> insertRecords(List<TableRecord> records) {
            throw new AssertionError("not used");
        }

        public Mono<Void> updateAndInsertRecords(List<CassandraOperation.TableUpdate> u, List<TableRecord> i) {
            batchUpdates.add(u);
            batchInserts.add(i);
            return Mono.empty();
        }

        public Flux<Map<String, Object>> getRecordsByProperties(String k, String t, Map<String, Object> p,
                List<String> f, Integer l) {
            assertEquals("sunbird_courses", k);
            tables.add(t);
            keys.add(p);
            fields.add(f);
            return Flux.fromIterable(rows.getOrDefault(t, List.of()));
        }

        public Mono<Map<String, Object>> updateRecord(String k, String t, Map<String, Object> u,
                Map<String, Object> c) {
            singleUpdates.add(new CassandraOperation.TableUpdate(k, t, u, c));
            return Mono.just(u);
        }

        public Mono<Void> deleteRecord(String k, String t, Map<String, Object> c) {
            throw new AssertionError("not used");
        }
    }

    @Test
    void updateWritesGroupRetiredAndNewQuestionsInOneBatch() {
        ReadingCassandra c = new ReadingCassandra();
        CassandraQuestionGroupRepository repo = new CassandraQuestionGroupRepository(c, TestSettings.settings());
        Instant t = Instant.parse("2026-12-03T10:00:00.001Z");
        UUID old1 = UUID.randomUUID();
        UUID old2 = UUID.randomUUID();
        UUID n1 = UUID.randomUUID();
        repo.update(new QuestionGroupRepository.GroupChange("do_100", "do_300", "do_g1", "New title", null, "cc1", t),
                List.of(old1, old2), List.of(new QuestionGroupRepository.QuestionRow(n1, "TEXT", null,
                        "{\"text\":\"Q\"}", 100))).block(Duration.ofSeconds(5));

        assertEquals(1, c.batchUpdates.size(), "one batch");
        List<CassandraOperation.TableUpdate> updates = c.batchUpdates.get(0);
        assertEquals(3, updates.size());
        CassandraOperation.TableUpdate group = updates.get(0);
        assertEquals("rts_question_group", group.table());
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300", "group_id", "do_g1"), group.compositeKey());
        assertEquals(List.of("title", "description", "updated_by", "updated_on"),
                new ArrayList<>(group.updateAttributes().keySet()));
        assertTrue(group.updateAttributes().containsKey("description") && group.updateAttributes().get("description") == null,
                "a cleared description is written as null");
        assertEquals(t, group.updateAttributes().get("updated_on"));
        CassandraOperation.TableUpdate retired = updates.get(1);
        assertEquals("rts_question", retired.table());
        assertEquals(Map.of("program_id", "do_100", "group_id", "do_g1", "question_id", old1), retired.compositeKey());
        assertEquals("DELETED", retired.updateAttributes().get("status"));
        assertEquals(old2, updates.get(2).compositeKey().get("question_id"));

        List<TableRecord> inserts = c.batchInserts.get(0);
        assertEquals(1, inserts.size());
        Map<String, Object> q = inserts.get(0).values();
        assertEquals("rts_question", inserts.get(0).table());
        assertEquals(n1, q.get("question_id"));
        assertEquals("ACTIVE", q.get("status"));
        assertEquals("cc1", q.get("created_by"));
        assertEquals(t, q.get("created_on"));
        assertEquals(100, q.get("max_chars"));
    }

    @Test
    void markDeletedSetsTheStatusOnTheGroupRow() {
        ReadingCassandra c = new ReadingCassandra();
        Instant t = Instant.parse("2026-12-03T10:00:00.001Z");
        new CassandraQuestionGroupRepository(c, TestSettings.settings())
                .markDeleted("do_100", "do_300", "do_g1", "cc1", t).block(Duration.ofSeconds(5));
        assertEquals(1, c.singleUpdates.size());
        CassandraOperation.TableUpdate u = c.singleUpdates.get(0);
        assertEquals("sunbird_courses", u.keyspace());
        assertEquals("rts_question_group", u.table());
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300", "group_id", "do_g1"), u.compositeKey());
        assertEquals(Map.of("status", "DELETED", "updated_by", "cc1", "updated_on", t), u.updateAttributes());
    }

    @Test
    void findGroupReadsByTheFullKeyAndMapsTheRow() {
        ReadingCassandra c = new ReadingCassandra();
        Instant t = Instant.parse("2026-12-02T10:00:00Z");
        Map<String, Object> row = new java.util.HashMap<>();
        row.put("program_id", "do_100");
        row.put("session_id", "do_300");
        row.put("group_id", "do_g1");
        row.put("title", "Title");
        row.put("status", "ACTIVE");
        row.put("created_by", "cc1");
        row.put("created_on", t);
        row.put("updated_on", t);
        c.rows.put("rts_question_group", List.of(row));
        CassandraQuestionGroupRepository repo = new CassandraQuestionGroupRepository(c, TestSettings.settings());
        QuestionGroupRepository.StoredGroup g = repo.findGroup("do_100", "do_300", "do_g1")
                .blockOptional(Duration.ofSeconds(5)).orElseThrow();
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300", "group_id", "do_g1"), c.keys.get(0));
        assertEquals("Title", g.title());
        assertEquals(t, g.createdOn());
        assertNull(g.batchId());

        ReadingCassandra empty = new ReadingCassandra();
        assertTrue(new CassandraQuestionGroupRepository(empty, TestSettings.settings())
                .findGroup("do_100", "do_300", "do_x").blockOptional(Duration.ofSeconds(5)).isEmpty());
    }

    @Test
    void findQuestionsReadsThePartitionWithTheNeededColumns() {
        ReadingCassandra c = new ReadingCassandra();
        UUID id = UUID.randomUUID();
        c.rows.put("rts_question", List.of(Map.of("question_id", id, "type", "TEXT", "body", "{\"text\":\"Q\"}",
                "max_chars", 100, "status", "ACTIVE")));
        List<QuestionGroupRepository.StoredQuestion> qs = new CassandraQuestionGroupRepository(c,
                TestSettings.settings()).findQuestions("do_100", "do_g1").collectList().block(Duration.ofSeconds(5));
        assertEquals(Map.of("program_id", "do_100", "group_id", "do_g1"), c.keys.get(0));
        assertEquals(List.of("question_id", "type", "mode", "body", "max_chars", "status"), c.fields.get(0));
        assertEquals(id, qs.get(0).questionId());
        assertEquals(100, qs.get(0).maxChars());
    }

    @Test
    void isLaunchedLooksForTheGroupInTheSessionPartition() {
        ReadingCassandra c = new ReadingCassandra();
        c.rows.put("rts_session_link", List.of(Map.of("group_id", "do_other"), Map.of("group_id", "do_g1")));
        CassandraQuestionGroupRepository repo = new CassandraQuestionGroupRepository(c, TestSettings.settings());
        assertTrue(repo.isLaunched("do_100", "do_300", "do_g1").block(Duration.ofSeconds(5)));
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300"), c.keys.get(0));
        assertEquals(List.of("group_id"), c.fields.get(0));
        assertFalse(repo.isLaunched("do_100", "do_300", "do_g9").block(Duration.ofSeconds(5)));
    }

    @Test
    void countActiveBatchGroupsCountsOnlyThatBatchsActiveRowsInTheSession() {
        ReadingCassandra c = new ReadingCassandra();
        java.util.HashMap<String, Object> ccRow = new java.util.HashMap<>();
        ccRow.put("batch_id", null);
        ccRow.put("status", "ACTIVE");
        c.rows.put("rts_question_group", List.of(ccRow,
                Map.of("batch_id", "b1", "status", "ACTIVE"), Map.of("batch_id", "b1", "status", "ACTIVE"),
                Map.of("batch_id", "b1", "status", "DELETED"), Map.of("batch_id", "b2", "status", "ACTIVE")));
        CassandraQuestionGroupRepository repo = new CassandraQuestionGroupRepository(c, TestSettings.settings());
        assertEquals(2L, repo.countActiveBatchGroups("do_100", "do_300", "b1").block(Duration.ofSeconds(5)));
        assertEquals("rts_question_group", c.tables.get(0));
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300"), c.keys.get(0));
        assertEquals(List.of("batch_id", "status"), c.fields.get(0));
        assertEquals(0L, repo.countActiveBatchGroups("do_100", "do_300", "b7").block(Duration.ofSeconds(5)));
    }
}
