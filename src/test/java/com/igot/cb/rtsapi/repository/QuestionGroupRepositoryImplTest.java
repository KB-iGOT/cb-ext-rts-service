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
class QuestionGroupRepositoryImplTest {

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
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(cassandra,
                TestSettings.settings(), new ReadingCassandra().store);
        Instant now = Instant.parse("2026-12-02T10:00:00Z");
        UUID q1 = UUID.randomUUID();
        UUID q2 = UUID.randomUUID();
        repo.create(new QuestionGroupRepositoryImpl.GroupRow("do_100", "do_300", "do_g1", null, "Title", null, null,
                "ACTIVE", "cc1", now), List.of(
                        new QuestionGroupRepositoryImpl.QuestionRow(q1, "SINGLE", "GRADED", "{\"text\":\"Q1\"}", null),
                        new QuestionGroupRepositoryImpl.QuestionRow(q2, "TEXT", null, "{\"text\":\"Q2\"}", 100)))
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
        final List<CassandraOperation.TableUpdate> conditionalUpdates = new ArrayList<>();
        final List<Map<String, Object>> conditions = new ArrayList<>();
        /** What each status change in Redis answers (true = applied). */
        boolean applied = true;
        /** The status change in Redis was made: the next plain update is the one that follows it. */
        private boolean claimed;
        /** Records each status change as the condition it stands for (status, and the version if one was seen). */
        final QuestionGroupChangeGuardImpl store = new QuestionGroupChangeGuardImpl(null) {
            public Mono<Boolean> claimVersion(String groupId, Instant seen, Instant next) {
                return change(Map.of("updated_on", seen, "status", "ACTIVE"));
            }

            public Mono<Boolean> markDeleted(String groupId) {
                return change(Map.of("status", "ACTIVE"));
            }

            public Mono<Boolean> lock(String groupId, Instant seen) {
                return change(seen == null ? Map.of("status", "ACTIVE")
                        : Map.of("status", "ACTIVE", "updated_on", seen));
            }

            public Mono<Void> forget(String groupId) {
                forgotten.add(groupId);
                return Mono.empty();
            }
        };
        final List<String> forgotten = new ArrayList<>();
        /** Fails the plain updates when set. */
        RuntimeException failUpdates;

        private Mono<Boolean> change(Map<String, Object> condition) {
            conditions.add(condition);
            claimed = applied;
            return Mono.just(applied);
        }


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
            if (failUpdates != null) {
                return Mono.error(failUpdates);
            }
            (claimed ? conditionalUpdates : singleUpdates).add(new CassandraOperation.TableUpdate(k, t, u, c));
            claimed = false;
            return Mono.just(u);
        }


        public Mono<Void> deleteRecord(String k, String t, Map<String, Object> c) {
            throw new AssertionError("not used");
        }
    }

    @Test
    void updateClaimsTheVersionThenReplacesTheActiveQuestionsInOneBatch() {
        ReadingCassandra c = new ReadingCassandra();
        Instant read = Instant.parse("2026-12-03T09:00:00Z");
        Instant t = Instant.parse("2026-12-03T10:00:00.001Z");
        UUID old1 = UUID.randomUUID();
        UUID old2 = UUID.randomUUID();
        UUID gone = UUID.randomUUID();
        UUID n1 = UUID.randomUUID();
        c.rows.put("rts_question", List.of(question(old1, "ACTIVE", read), question(gone, "DELETED", read),
                question(old2, "ACTIVE", read)));
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(c, TestSettings.settings(),
                c.store);
        Boolean applied = repo.update(new QuestionGroupRepositoryImpl.InteractionChange("do_100", "do_300", "do_g1",
                "New title", null, "cc1", t), read, List.of(new QuestionGroupRepositoryImpl.QuestionRow(n1, "TEXT", null,
                        "{\"text\":\"Q\"}", 100))).block(Duration.ofSeconds(5));
        assertEquals(Boolean.TRUE, applied);

        // 1. the group row, only if still ACTIVE at the version the caller read
        assertEquals(1, c.conditionalUpdates.size());
        CassandraOperation.TableUpdate group = c.conditionalUpdates.get(0);
        assertEquals("rts_question_group", group.table());
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300", "group_id", "do_g1"), group.compositeKey());
        assertEquals(List.of("title", "description", "updated_by", "updated_on"),
                new ArrayList<>(group.updateAttributes().keySet()));
        assertTrue(group.updateAttributes().containsKey("description")
                && group.updateAttributes().get("description") == null, "a cleared description is written as null");
        assertEquals(t, group.updateAttributes().get("updated_on"));
        assertEquals(Map.of("updated_on", read, "status", "ACTIVE"), c.conditions.get(0));

        // 2. the questions, in one batch of the question partition: the ACTIVE ones retired, the new one written
        assertEquals(1, c.batchUpdates.size(), "one batch");
        List<CassandraOperation.TableUpdate> updates = c.batchUpdates.get(0);
        assertEquals(2, updates.size(), "only the ACTIVE questions are retired");
        updates.forEach(u -> assertEquals("rts_question", u.table()));
        assertEquals(Map.of("program_id", "do_100", "group_id", "do_g1", "question_id", old1),
                updates.get(0).compositeKey());
        assertEquals("DELETED", updates.get(0).updateAttributes().get("status"));
        assertEquals(old2, updates.get(1).compositeKey().get("question_id"));

        List<TableRecord> inserts = c.batchInserts.get(0);
        assertEquals(1, inserts.size());
        Map<String, Object> q = inserts.get(0).values();
        assertEquals("rts_question", inserts.get(0).table());
        assertEquals(n1, q.get("question_id"));
        assertEquals("ACTIVE", q.get("status"));
        assertEquals("cc1", q.get("created_by"));
        assertEquals(t, q.get("created_on"));
        assertEquals(t, q.get("updated_on"), "the questions carry the group's new version");
        assertEquals(100, q.get("max_chars"));
    }

    @Test
    void patchEditsInPlaceRestampsKeptAddsAndRetiresTheRestInOneBatch() {
        ReadingCassandra c = new ReadingCassandra();
        Instant read = Instant.parse("2026-12-03T09:00:00Z");
        Instant t = Instant.parse("2026-12-03T10:00:00.001Z");
        UUID edited = UUID.randomUUID();
        UUID kept = UUID.randomUUID();
        UUID removed = UUID.randomUUID();
        UUID gone = UUID.randomUUID();
        UUID added = UUID.randomUUID();
        c.rows.put("rts_question", List.of(question(edited, "ACTIVE", read), question(kept, "ACTIVE", read),
                question(gone, "DELETED", read), question(removed, "ACTIVE", read)));
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(c, TestSettings.settings(),
                c.store);
        Boolean applied = repo.patch(new QuestionGroupRepositoryImpl.InteractionChange("do_100", "do_300", "do_g1", "T",
                "D",
                        "cc2", t), read,
                List.of(new QuestionGroupRepositoryImpl.QuestionRow(edited, "SINGLE", "GRADED", "{\"text\":\"fixed\"}",
                        null)),
                List.of(kept),
                List.of(new QuestionGroupRepositoryImpl.QuestionRow(added, "TEXT", null, "{\"text\":\"new\"}", 100)))
                .block(Duration.ofSeconds(5));
        assertEquals(Boolean.TRUE, applied);
        // same version guard as #3 Update
        assertEquals(Map.of("updated_on", read, "status", "ACTIVE"), c.conditions.get(0));
        assertEquals(1, c.batchUpdates.size(), "one batch");
        List<CassandraOperation.TableUpdate> updates = c.batchUpdates.get(0);
        assertEquals(3, updates.size(), "edited, kept, removed; the already DELETED row is left alone");
        Map<String, Object> e = updates.get(0).updateAttributes();
        assertEquals(edited, updates.get(0).compositeKey().get("question_id"), "same question_id");
        assertEquals("{\"text\":\"fixed\"}", e.get("body"));
        assertEquals("cc2", e.get("updated_by"));
        assertEquals(t, e.get("updated_on"));
        assertFalse(e.containsKey("created_by") || e.containsKey("created_on"), "created fields kept");
        assertEquals(kept, updates.get(1).compositeKey().get("question_id"));
        assertEquals(Map.of("updated_on", t), updates.get(1).updateAttributes(), "kept: only the new version");
        assertEquals(removed, updates.get(2).compositeKey().get("question_id"));
        assertEquals("DELETED", updates.get(2).updateAttributes().get("status"));
        List<TableRecord> inserts = c.batchInserts.get(0);
        assertEquals(1, inserts.size());
        assertEquals(added, inserts.get(0).values().get("question_id"));
        assertEquals(t, inserts.get(0).values().get("updated_on"));
    }

    @Test
    void patchThatLosesTheVersionWritesNoQuestions() {
        ReadingCassandra c = new ReadingCassandra();
        c.applied = false;
        Instant read = Instant.parse("2026-12-03T09:00:00Z");
        Boolean applied = new QuestionGroupRepositoryImpl(c, TestSettings.settings(), c.store)
                .patch(new QuestionGroupRepositoryImpl.InteractionChange("do_100", "do_300", "do_g1", "T", null, "cc1",
                        read.plusSeconds(1)), read, List.of(), List.of(UUID.randomUUID()), List.of())
                .block(Duration.ofSeconds(5));
        assertEquals(Boolean.FALSE, applied);
        assertTrue(c.batchUpdates.isEmpty(), "no question written");
    }

    @Test
    void updateThatLosesTheVersionWritesNoQuestions() {
        ReadingCassandra c = new ReadingCassandra();
        c.applied = false;
        Instant read = Instant.parse("2026-12-03T09:00:00Z");
        Boolean applied = new QuestionGroupRepositoryImpl(c, TestSettings.settings(), c.store)
                .update(new QuestionGroupRepositoryImpl.InteractionChange("do_100", "do_300", "do_g1", "T", null, "cc1",
                        read.plusSeconds(1)), read, List.of(new QuestionGroupRepositoryImpl.QuestionRow(UUID.randomUUID(),
                                "TEXT", null, "{\"text\":\"Q\"}", 100)))
                .block(Duration.ofSeconds(5));
        assertEquals(Boolean.FALSE, applied);
        assertTrue(c.batchUpdates.isEmpty(), "no question written");
        assertTrue(c.tables.isEmpty(), "the questions are not even read");
    }

    @Test
    void markDeletedSetsTheStatusOnlyWhileActive() {
        ReadingCassandra c = new ReadingCassandra();
        Instant t = Instant.parse("2026-12-03T10:00:00.001Z");
        assertEquals(Boolean.TRUE, new QuestionGroupRepositoryImpl(c, TestSettings.settings(), c.store)
                .markDeleted("do_100", "do_300", "do_g1", "cc1", t).block(Duration.ofSeconds(5)));
        assertTrue(c.singleUpdates.isEmpty());
        assertEquals(1, c.conditionalUpdates.size());
        CassandraOperation.TableUpdate u = c.conditionalUpdates.get(0);
        assertEquals("sunbird_courses", u.keyspace());
        assertEquals("rts_question_group", u.table());
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300", "group_id", "do_g1"), u.compositeKey());
        assertEquals(Map.of("status", "DELETED", "updated_by", "cc1", "updated_on", t), u.updateAttributes());
        assertEquals(Map.of("status", "ACTIVE"), c.conditions.get(0));

        c.applied = false;
        assertEquals(Boolean.FALSE, new QuestionGroupRepositoryImpl(c, TestSettings.settings(), c.store)
                .markDeleted("do_100", "do_300", "do_g1", "cc1", t).block(Duration.ofSeconds(5)),
                "already deleted");
    }

    @Test
    void failedWriteAfterTheStatusChangeForgetsTheRedisStatus() {
        ReadingCassandra c = new ReadingCassandra();
        c.failUpdates = new IllegalStateException("down");
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(c, TestSettings.settings(),
                c.store);
        Mono<Boolean> delete = repo.markDeleted("do_100", "do_300", "do_g1", "cc1", Instant.now());
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, delete::block);
        assertEquals(List.of("do_g1"), c.forgotten);
    }

    @Test
    void lockNeedsActiveAndTheVersionTheLaunchRead() {
        ReadingCassandra c = new ReadingCassandra();
        Instant v1 = Instant.parse("2026-12-03T09:00:00Z");
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(c, TestSettings.settings(),
                c.store);
        assertEquals(Boolean.TRUE, repo.lock("do_100", "do_300", "do_g1", v1).block(Duration.ofSeconds(5)));
        CassandraOperation.TableUpdate u = c.conditionalUpdates.get(0);
        assertEquals(Map.of("status", "LOCKED"), u.updateAttributes(), "updated_on is not touched");
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300", "group_id", "do_g1"), u.compositeKey());
        assertEquals(Map.of("status", "ACTIVE", "updated_on", v1), c.conditions.get(0));
        repo.lock("do_100", "do_300", "do_g1", null).block(Duration.ofSeconds(5));
        assertEquals(Map.of("status", "ACTIVE"), c.conditions.get(1), "no version: status only");
    }

    @Test
    void currentQuestionsAreTheSetOfTheGroupsVersion() {
        Instant v1 = Instant.parse("2026-12-03T09:00:00Z");
        Instant v2 = v1.plusSeconds(1);
        Instant lost = v1.plusMillis(500);
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        UUID dup = UUID.randomUUID();
        UUID old = UUID.randomUUID();
        List<QuestionGroupRepositoryImpl.StoredQuestion> all = List.of(stored(old, "DELETED", v2), stored(dup, "ACTIVE",
                lost), stored(a, "ACTIVE", v2), stored(b, "ACTIVE", v2));
        assertEquals(List.of(a, b), ids(QuestionGroupRepositoryImpl.currentQuestions(v2, all)),
                "a set left ACTIVE by an older save is hidden");
        assertEquals(List.of(a, b), ids(QuestionGroupRepositoryImpl.currentQuestions(v2.plusSeconds(1), all)),
                "group saved but its questions not: the newest set");
        assertEquals(List.of(dup), ids(QuestionGroupRepositoryImpl.currentQuestions(lost, all)));
        List<QuestionGroupRepositoryImpl.StoredQuestion> unknown = List.of(
                new QuestionGroupRepositoryImpl.StoredQuestion(a, "TEXT", null, "{}", 10, "ACTIVE"),
                new QuestionGroupRepositoryImpl.StoredQuestion(b, "TEXT", null, "{}", 10, "DELETED"));
        assertEquals(List.of(a), ids(QuestionGroupRepositoryImpl.currentQuestions(v1, unknown)));
        assertTrue(QuestionGroupRepositoryImpl.currentQuestions(v1, List.of()).isEmpty());
    }

    private static Map<String, Object> question(UUID id, String status, Instant updatedOn) {
        Map<String, Object> m = new java.util.HashMap<>();
        m.put("question_id", id);
        m.put("type", "TEXT");
        m.put("status", status);
        m.put("updated_on", updatedOn);
        return m;
    }

    private static QuestionGroupRepositoryImpl.StoredQuestion stored(UUID id, String status, Instant updatedOn) {
        return new QuestionGroupRepositoryImpl.StoredQuestion(id, "TEXT", null, "{}", 10, status, updatedOn);
    }

    private static List<UUID> ids(List<QuestionGroupRepositoryImpl.StoredQuestion> qs) {
        return qs.stream().map(QuestionGroupRepositoryImpl.StoredQuestion::questionId).toList();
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
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(c, TestSettings.settings(),
                c.store);
        QuestionGroupRepositoryImpl.StoredInteraction g = repo.findGroup("do_100", "do_300", "do_g1")
                .blockOptional(Duration.ofSeconds(5)).orElseThrow();
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300", "group_id", "do_g1"), c.keys.get(0));
        assertEquals("Title", g.title());
        assertEquals(t, g.createdOn());
        assertNull(g.batchId());

        ReadingCassandra empty = new ReadingCassandra();
        assertTrue(new QuestionGroupRepositoryImpl(empty, TestSettings.settings(), empty.store)
                .findGroup("do_100", "do_300", "do_x").blockOptional(Duration.ofSeconds(5)).isEmpty());
    }

    @Test
    void findQuestionsReadsThePartitionWithTheNeededColumns() {
        ReadingCassandra c = new ReadingCassandra();
        UUID id = UUID.randomUUID();
        Instant v = Instant.parse("2026-12-03T09:00:00Z");
        c.rows.put("rts_question", List.of(Map.of("question_id", id, "type", "TEXT", "body", "{\"text\":\"Q\"}",
                "max_chars", 100, "status", "ACTIVE", "updated_on", v)));
        List<QuestionGroupRepositoryImpl.StoredQuestion> qs = new QuestionGroupRepositoryImpl(c,
                TestSettings.settings(), c.store).findQuestions("do_100", "do_g1").collectList()
                .block(Duration.ofSeconds(5));
        assertEquals(Map.of("program_id", "do_100", "group_id", "do_g1"), c.keys.get(0));
        assertEquals(List.of("question_id", "type", "mode", "body", "max_chars", "status", "updated_on"),
                c.fields.get(0));
        assertEquals(id, qs.get(0).questionId());
        assertEquals(v, qs.get(0).updatedOn(), "the save version, for currentQuestions");
        assertEquals(100, qs.get(0).maxChars());
    }

    @Test
    void isLaunchedLooksForTheGroupInTheSessionPartition() {
        ReadingCassandra c = new ReadingCassandra();
        c.rows.put("rts_session_link", List.of(Map.of("group_id", "do_other"), Map.of("group_id", "do_g1")));
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(c, TestSettings.settings(),
                c.store);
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
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(c, TestSettings.settings(),
                c.store);
        assertEquals(2L, repo.countActiveBatchGroups("do_100", "do_300", "b1").block(Duration.ofSeconds(5)));
        assertEquals("rts_question_group", c.tables.get(0));
        assertEquals(Map.of("program_id", "do_100", "session_id", "do_300"), c.keys.get(0));
        assertEquals(List.of("batch_id", "status"), c.fields.get(0));
        assertEquals(0L, repo.countActiveBatchGroups("do_100", "do_300", "b7").block(Duration.ofSeconds(5)));
    }
}
