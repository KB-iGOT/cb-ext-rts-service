package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.Row;
import com.igot.cb.rtsapi.cassandra.CassandraOperationImpl;
import com.igot.cb.rtsapi.cassandra.CassandraSessionProvider;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.support.IdGenerator;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Real write and read-back against the RTS tables. Runs only when RTS_IT_CASSANDRA is set, e.g. through a tunnel:
 * {@code RTS_IT_CASSANDRA=localhost:9042 RTS_IT_CASSANDRA_DC=datacenter1 mvn test -Dtest=QuestionGroupRepositoryImplIT}.
 * Writes rows under program id "do_rtsit" and deletes them at the end.
 */
@EnabledIfEnvironmentVariable(named = "RTS_IT_CASSANDRA", matches = ".+")
class QuestionGroupRepositoryImplIT {

    @Test
    void createReadUpdateDeleteAgainstTheRealTables() {
        String dc = System.getenv().getOrDefault("RTS_IT_CASSANDRA_DC", "datacenter1");
        String ks = System.getenv().getOrDefault("RTS_IT_CASSANDRA_KEYSPACE", "sunbird_courses");
        RtsApiSettings s = new RtsApiSettings("user_roles", List.of("CONTENT_CREATOR"),
                new RtsApiSettings.Cassandra(List.of(System.getenv("RTS_IT_CASSANDRA").split(",")), dc, ks,
                        System.getenv("RTS_IT_CASSANDRA_USERNAME"), System.getenv("RTS_IT_CASSANDRA_PASSWORD"),
                        Duration.ofSeconds(5), null),
                null, null, new RtsApiSettings.Limits(200, 1000, 10, 1000, 2, 8, 500, Map.of(), 3, 65536, 10),
                new RtsApiSettings.RateLimit(0), new RtsApiSettings.Images(List.of(), 2048), null, null);
        CassandraSessionProvider sessions = new CassandraSessionProvider(s);
        QuestionGroupRepositoryImpl repo = new QuestionGroupRepositoryImpl(
                new CassandraOperationImpl(sessions), s, new FakeQuestionGroupChangeGuard());
        IdGenerator ids = new IdGenerator();
        String groupId = ids.groupId();
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        List<QuestionGroupRepositoryImpl.QuestionRow> qs = List.of(
                new QuestionGroupRepositoryImpl.QuestionRow(ids.questionId(), "SINGLE", "POLL", "{\"text\":\"Q1\"}", null),
                new QuestionGroupRepositoryImpl.QuestionRow(ids.questionId(), "TEXT", null, "{\"text\":\"Q2\"}", 100),
                new QuestionGroupRepositoryImpl.QuestionRow(ids.questionId(), "WORD_CLOUD", null, "{\"text\":\"Q3\"}", 20));
        repo.create(new QuestionGroupRepositoryImpl.GroupRow("do_rtsit", "do_rtsit_s", groupId, null, "IT group", null,
                null, "ACTIVE", "it-user", now), qs).block(Duration.ofSeconds(20));

        // read side (#2 Read), through the same repository
        QuestionGroupRepositoryImpl.StoredInteraction stored = repo.findGroup("do_rtsit", "do_rtsit_s", groupId)
                .blockOptional(Duration.ofSeconds(20)).orElseThrow();
        assertEquals("IT group", stored.title());
        assertEquals(now, stored.createdOn());
        List<QuestionGroupRepositoryImpl.StoredQuestion> read = repo.findQuestions("do_rtsit", groupId).collectList()
                .block(Duration.ofSeconds(20));
        assertEquals(List.of("SINGLE", "TEXT", "WORD_CLOUD"),
                read.stream().map(QuestionGroupRepositoryImpl.StoredQuestion::type).toList());
        assertEquals(Boolean.FALSE, repo.isLaunched("do_rtsit", "do_rtsit_s", groupId).block(Duration.ofSeconds(20)));
        assertTrue(repo.findGroup("do_rtsit", "do_rtsit_s", "do_nothere").blockOptional(Duration.ofSeconds(20)).isEmpty());

        // #3 Update: the group row only if still at the version read (lightweight transaction), then the questions
        // in one batch: the old ones DELETED, the new one ACTIVE
        Instant later = now.plusMillis(5);
        java.util.UUID replacement = ids.questionId();
        assertEquals(Boolean.TRUE, repo.update(new QuestionGroupRepositoryImpl.InteractionChange("do_rtsit", "do_rtsit_s",
                groupId, "IT group v2", null, "it-user-2", later), now,
                List.of(new QuestionGroupRepositoryImpl.QuestionRow(replacement, "TEXT", null, "{\"text\":\"Q4\"}", 50)))
                .block(Duration.ofSeconds(20)));
        // a second save of the same (now old) version, as from a simultaneous request: refused, nothing written
        assertEquals(Boolean.FALSE, repo.update(new QuestionGroupRepositoryImpl.InteractionChange("do_rtsit", "do_rtsit_s",
                groupId, "IT group lost", null, "it-user-3", later.plusMillis(1)), now,
                List.of(new QuestionGroupRepositoryImpl.QuestionRow(ids.questionId(), "TEXT", null, "{\"text\":\"Q5\"}",
                        50))).block(Duration.ofSeconds(20)));
        QuestionGroupRepositoryImpl.StoredInteraction v2 = repo.findGroup("do_rtsit", "do_rtsit_s", groupId)
                .blockOptional(Duration.ofSeconds(20)).orElseThrow();
        assertEquals("IT group v2", v2.title());
        assertEquals(later, v2.updatedOn());
        assertEquals("it-user-2", v2.updatedBy());
        assertEquals(now, v2.createdOn(), "created fields kept");
        List<QuestionGroupRepositoryImpl.StoredQuestion> afterUpdate = repo.findQuestions("do_rtsit", groupId)
                .collectList().block(Duration.ofSeconds(20));
        assertEquals(List.of(replacement), afterUpdate.stream().filter(q -> "ACTIVE".equals(q.status()))
                .map(QuestionGroupRepositoryImpl.StoredQuestion::questionId).toList());
        assertEquals(3, afterUpdate.stream().filter(q -> "DELETED".equals(q.status())).count());
        assertEquals(List.of(replacement), QuestionGroupRepositoryImpl.currentQuestions(v2.updatedOn(), afterUpdate)
                .stream().map(QuestionGroupRepositoryImpl.StoredQuestion::questionId).toList());

        // #4 Delete (soft), only while ACTIVE: a second delete changes nothing
        assertEquals(Boolean.TRUE, repo.markDeleted("do_rtsit", "do_rtsit_s", groupId, "it-user-2",
                later.plusMillis(1)).block(Duration.ofSeconds(20)));
        assertEquals(Boolean.FALSE, repo.markDeleted("do_rtsit", "do_rtsit_s", groupId, "it-user-3",
                later.plusMillis(2)).block(Duration.ofSeconds(20)));
        assertEquals(Boolean.FALSE, repo.update(new QuestionGroupRepositoryImpl.InteractionChange("do_rtsit", "do_rtsit_s",
                groupId, "IT group v3", null, "it-user-2", later.plusMillis(3)), later, List.of())
                .block(Duration.ofSeconds(20)), "a deleted interaction is not updated");
        assertEquals("DELETED", repo.findGroup("do_rtsit", "do_rtsit_s", groupId).blockOptional(Duration.ofSeconds(20))
                .orElseThrow().status());

        CqlSession session = sessions.session().block(Duration.ofSeconds(20));
        try {
            Row g = session.execute("SELECT title, description, batch_id, created_on, status FROM rts_question_group "
                    + "WHERE program_id = ? AND session_id = ? AND group_id = ?", "do_rtsit", "do_rtsit_s", groupId)
                    .one();
            assertEquals("IT group v2", g.getString("title"));
            assertNull(g.getString("description"));
            assertNull(g.getString("batch_id"));
            assertEquals(now, g.getInstant("created_on"));
            assertEquals("DELETED", g.getString("status"));
            List<Row> rows = session.execute("SELECT question_id, type FROM rts_question WHERE program_id = ? "
                    + "AND group_id = ?", "do_rtsit", groupId).all();
            assertEquals(List.of("SINGLE", "TEXT", "WORD_CLOUD", "TEXT"),
                    rows.stream().map(r -> r.getString("type")).toList());
            assertEquals(qs.get(0).questionId(), rows.get(0).getUuid("question_id"));
        } finally {
            session.execute("DELETE FROM rts_question WHERE program_id = ? AND group_id = ?", "do_rtsit", groupId);
            session.execute("DELETE FROM rts_question_group WHERE program_id = ? AND session_id = ? AND group_id = ?",
                    "do_rtsit", "do_rtsit_s", groupId);
            session.close();
        }
    }
}
