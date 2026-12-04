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
import com.igot.cb.rtsapi.repository.BatchRepository.BatchView;
import java.time.Duration;
import java.util.HashMap;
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
        row.put("status", 1);
        when(cassandra.getRecordsByProperties(eq("sunbird_courses"), eq("course_batch"), any(Map.class), any(List.class),
                eq(1))).thenAnswer(i -> {
                    key.set(i.getArgument(2));
                    fields.set(i.getArgument(3));
                    return Flux.just(row);
                });
        BatchView b = new CassandraBatchRepository(cassandra, TestSettings.settings()).findBatch("do_100", "b1")
                .block(Duration.ofSeconds(5));
        assertEquals(new BatchView("do_100", "b1", "nlt1", List.of("co1", "co2"), 1), b);
        assertEquals(Map.of("courseid", "do_100", "batchid", "b1"), key.get(), "the primary key: one row");
        assertFalse(fields.get().contains("batch_attributes"), "the large JSON column is not read");
        assertFalse(b.closed());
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

    @Test
    void missingColumnsAndCompletedStatus() {
        Map<String, Object> row = new HashMap<>();
        row.put("courseid", "do_100");
        row.put("batchid", "b1");
        BatchView b = CassandraBatchRepository.toBatch(row);
        assertTrue(b.coTrainers().isEmpty());
        assertNull(b.status());
        assertFalse(b.closed());
        assertTrue(new BatchView("do_100", "b1", "x", null, 2).closed(), "2 = completed");
    }
}
