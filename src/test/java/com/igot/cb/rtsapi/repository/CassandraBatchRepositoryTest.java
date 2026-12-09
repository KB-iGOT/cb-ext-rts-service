package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.repository.BatchRepository.BatchView;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

/** course_batch read by (courseid, batchid), only the columns the access checks need. */
class CassandraBatchRepositoryTest {

    @Test
    @SuppressWarnings("unchecked")
    void readsTheBatchByProgramAndBatchId() {
        CassandraOperation cassandra = mock(CassandraOperation.class);
        AtomicReference<Map<String, Object>> key = new AtomicReference<>();
        AtomicReference<List<String>> fields = new AtomicReference<>();
        Map<String, Object> row = new HashMap<>();
        row.put("courseid", "do_100");
        row.put("batchid", "b1");
        row.put("createdby", "nlt1");
        row.put("cotrainers", List.of("co1", "co2"));
        // course-service saves a day as 00:00 UTC + 5h30m
        row.put("start_date", Instant.parse("2026-12-01T05:30:00Z"));
        row.put("end_date", Instant.parse("2026-12-10T05:30:00Z"));
        when(cassandra.getRecordsByProperties(eq("sunbird_courses"), eq("course_batch"), any(Map.class), any(List.class),
                eq(1))).thenAnswer(i -> {
                    key.set(i.getArgument(2));
                    fields.set(i.getArgument(3));
                    return Flux.just(row);
                });
        BatchView b = new CassandraBatchRepository(cassandra, TestSettings.settings()).findBatch("do_100", "b1")
                .block(Duration.ofSeconds(5));
        assertEquals(new BatchView("do_100", "b1", "nlt1", List.of("co1", "co2"), LocalDate.of(2026, 12, 1),
                LocalDate.of(2026, 12, 10)), b);
        assertEquals(Map.of("courseid", "do_100", "batchid", "b1"), key.get(), "the primary key: one row");
        assertFalse(fields.get().contains("batch_attributes"), "the large JSON column is not read");
        assertTrue(fields.get().containsAll(List.of("start_date", "end_date")));
        assertFalse(fields.get().contains("status"), "status lags the dates; not read");
    }

    @Test
    @SuppressWarnings("unchecked")
    void noRowIsEmpty() {
        CassandraOperation cassandra = mock(CassandraOperation.class);
        when(cassandra.getRecordsByProperties(anyString(), anyString(), any(Map.class), any(List.class), eq(1)))
                .thenReturn(Flux.empty());
        assertNull(new CassandraBatchRepository(cassandra, TestSettings.settings()).findBatch("do_100", "b9")
                .block(Duration.ofSeconds(5)));
    }

    /** Answers each enrolment table's read with the given row (null = no row) and records the tables read. */
    @SuppressWarnings("unchecked")
    private static CassandraOperation enrolments(Map<String, Map<String, Object>> rowsByTable, List<String> read,
            AtomicReference<Map<String, Object>> key) {
        CassandraOperation cassandra = mock(CassandraOperation.class);
        when(cassandra.getRecordsByProperties(eq("sunbird_courses"), anyString(), any(Map.class), any(List.class),
                eq(1))).thenAnswer(i -> {
                    String table = i.getArgument(1);
                    read.add(table);
                    key.set(i.getArgument(2));
                    Map<String, Object> row = rowsByTable.get(table);
                    return row == null ? Flux.empty() : Flux.just(row);
                });
        return cassandra;
    }

    private static Boolean enrolled(CassandraOperation cassandra) {
        return new CassandraBatchRepository(cassandra, TestSettings.settings()).isEnrolled("u1", "do_100", "b1")
                .block(Duration.ofSeconds(5));
    }

    @Test
    void enrolledInV2IsEnoughAndTheOlderTableIsNotRead() {
        List<String> read = new ArrayList<>();
        AtomicReference<Map<String, Object>> key = new AtomicReference<>();
        CassandraOperation cassandra = enrolments(Map.of("user_enrolments_v2", Map.of("active", true)), read, key);
        assertTrue(enrolled(cassandra));
        assertEquals(List.of("user_enrolments_v2"), read);
        assertEquals(Map.of("userid", "u1", "courseid", "do_100", "batchid", "b1"), key.get(), "the primary key");
    }

    @Test
    void noV2RowFallsBackToTheOlderTable() {
        List<String> read = new ArrayList<>();
        CassandraOperation cassandra = enrolments(Map.of("user_enrolments", Map.of("active", true)), read,
                new AtomicReference<>());
        assertTrue(enrolled(cassandra));
        assertEquals(List.of("user_enrolments_v2", "user_enrolments"), read);
    }

    @Test
    void inNeitherTableIsNotEnrolled() {
        List<String> read = new ArrayList<>();
        assertFalse(enrolled(enrolments(Map.of(), read, new AtomicReference<>())));
        assertEquals(List.of("user_enrolments_v2", "user_enrolments"), read);
    }

    @Test
    void inactiveV2RowDecidesWithoutTheOlderTable() {
        List<String> read = new ArrayList<>();
        CassandraOperation cassandra = enrolments(Map.of("user_enrolments_v2", Map.of("active", false),
                "user_enrolments", Map.of("active", true)), read, new AtomicReference<>());
        assertFalse(enrolled(cassandra), "a withdrawn v2 enrolment is not revived by an old row");
        assertEquals(List.of("user_enrolments_v2"), read);
    }

    @Test
    void rowWithoutActiveIsNotEnrolled() {
        assertFalse(enrolled(enrolments(Map.of("user_enrolments_v2", new HashMap<>()), new ArrayList<>(),
                new AtomicReference<>())));
    }

    @Test
    void enrolmentTablesDefaultToV2ThenTheOlderOne() {
        assertEquals(List.of("user_enrolments_v2", "user_enrolments"),
                new RtsApiSettings.Cassandra(List.of("h:9042"), "dc", "ks", "", "", Duration.ofSeconds(1), null)
                        .enrolmentTables());
        assertEquals(List.of("user_enrolments_v2", "user_enrolments"),
                new RtsApiSettings.Cassandra(List.of("h:9042"), "dc", "ks", "", "", Duration.ofSeconds(1), List.of())
                        .enrolmentTables());
        assertEquals(List.of("user_enrolments_v2"),
                new RtsApiSettings.Cassandra(List.of("h:9042"), "dc", "ks", "", "", Duration.ofSeconds(1),
                        List.of("user_enrolments_v2")).enrolmentTables());
    }

    @Test
    @SuppressWarnings("unchecked")
    void batchAttributesAreReadOnlyWhenAskedAndBlankIsEmpty() {
        CassandraOperation cassandra = mock(CassandraOperation.class);
        AtomicReference<List<String>> fields = new AtomicReference<>();
        Map<String, Object> row = new HashMap<>();
        row.put("batch_attributes", "{\"sessionDetails_v2\":[]}");
        when(cassandra.getRecordsByProperties(eq("sunbird_courses"), eq("course_batch"), any(Map.class),
                any(List.class), eq(1))).thenAnswer(i -> {
                    fields.set(i.getArgument(3));
                    return Flux.just(row);
                });
        CassandraBatchRepository repo = new CassandraBatchRepository(cassandra, TestSettings.settings());
        assertEquals("{\"sessionDetails_v2\":[]}", repo.findBatchAttributes("do_100", "b1").block(Duration.ofSeconds(5)));
        assertEquals(List.of("batch_attributes"), fields.get());
        row.put("batch_attributes", " ");
        assertNull(repo.findBatchAttributes("do_100", "b1").block(Duration.ofSeconds(5)));
        row.remove("batch_attributes");
        assertNull(repo.findBatchAttributes("do_100", "b1").block(Duration.ofSeconds(5)));
    }

    @Test
    void missingColumnsMeanNoDateLimit() {
        Map<String, Object> row = new HashMap<>();
        row.put("courseid", "do_100");
        row.put("batchid", "b1");
        BatchView b = CassandraBatchRepository.toBatch(row);
        assertTrue(b.coTrainers().isEmpty());
        assertNull(b.startDate());
        assertNull(b.endDate());
        assertFalse(b.notStarted(LocalDate.of(2000, 1, 1)));
        assertFalse(b.ended(LocalDate.of(2100, 1, 1)));
    }

    @Test
    void daysAreReadInIst() {
        // a day saved as 00:00 IST (18:30 UTC the day before) is still that day
        assertEquals(LocalDate.of(2026, 12, 1), CassandraBatchRepository.day(Instant.parse("2026-11-30T18:30:00Z")));
        assertEquals(LocalDate.of(2026, 12, 1),
                CassandraBatchRepository.day(Date.from(Instant.parse("2026-12-01T05:30:00Z"))));
        assertNull(CassandraBatchRepository.day("2026-12-01"));
    }

    @Test
    void runningIncludesTheFirstAndLastDay() {
        BatchView b = new BatchView("do_100", "b1", "x", null, LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 10));
        assertTrue(b.notStarted(LocalDate.of(2026, 11, 30)));
        assertFalse(b.notStarted(LocalDate.of(2026, 12, 1)));
        assertFalse(b.ended(LocalDate.of(2026, 12, 10)));
        assertTrue(b.ended(LocalDate.of(2026, 12, 11)));
    }
}
