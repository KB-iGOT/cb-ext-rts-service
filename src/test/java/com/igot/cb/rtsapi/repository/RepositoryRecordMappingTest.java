package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredInteraction;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredQuestion;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Rows and stored values map back to the records the services use (Impl classes, no interfaces in between). */
class RepositoryRecordMappingTest {

    static final Instant ON = Instant.parse("2026-12-15T05:00:00Z");

    @Test
    void aBatchWithoutCoTrainersHasAnEmptyList() {
        BatchView batch = new BatchView("do_100", "b1", "nlt1", null, null, null);
        assertTrue(batch.coTrainers().isEmpty());
    }

    @Test
    void withoutAGroupVersionTheActiveQuestionsAreCurrent() {
        StoredQuestion active = new StoredQuestion(UUID.randomUUID(), "SINGLE", "GRADED", "{}", null,
                Constants.STATUS_ACTIVE, ON);
        StoredQuestion deleted = new StoredQuestion(UUID.randomUUID(), "SINGLE", "GRADED", "{}", null,
                Constants.STATUS_DELETED, ON);
        assertEquals(List.of(active), QuestionGroupRepositoryImpl.currentQuestions(null, List.of(active, deleted)));
    }

    @Test
    void aQuestionGroupRowIsReadIntoAStoredInteraction() {
        CassandraOperation cassandra = mock(CassandraOperation.class);
        Map<String, Object> row = new HashMap<>();
        row.put(Constants.PROGRAM_ID, "do_100");
        row.put(Constants.SESSION_ID, "do_300");
        row.put(Constants.GROUP_ID, "g1");
        row.put(Constants.STATUS, Constants.STATUS_LOCKED);
        row.put(Constants.CREATED_BY, "cc1");
        row.put(Constants.UPDATED_ON, ON);
        when(cassandra.getRecordsByProperties(anyString(), eq(Constants.TABLE_RTS_QUESTION_GROUP), anyMap(), isNull(),
                eq(1))).thenReturn(Flux.just(row));
        QuestionGroupRepositoryImpl repository = new QuestionGroupRepositoryImpl(cassandra, TestSettings.settings(),
                null);
        StoredInteraction group = repository.findGroup("do_100", "do_300", "g1").block();
        assertEquals("g1", group.groupId());
        assertEquals(Constants.STATUS_LOCKED, group.status());
        assertEquals("cc1", group.createdBy());
        assertEquals(ON, group.updatedOn());
    }

    @Test
    @SuppressWarnings("unchecked")
    void anRtsSessionClaimedInRedisIsReadBackAsTheSameRecord() {
        ReactiveStringRedisTemplate redis = mock(ReactiveStringRedisTemplate.class);
        ReactiveValueOperations<String, String> ops = mock(ReactiveValueOperations.class);
        Map<String, String> stored = new HashMap<>();
        when(redis.opsForValue()).thenReturn(ops);
        when(ops.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenAnswer(i -> {
            stored.put(i.getArgument(0), i.getArgument(1));
            return Mono.just(true);
        });
        when(ops.get(anyString())).thenAnswer(i -> Mono.justOrEmpty(stored.get(i.<String>getArgument(0))));
        RtsSessionStoreImpl store = new RtsSessionStoreImpl(redis, new ObjectMapper());
        RtsSessionRecord launched = new RtsSessionRecord("do_100", "do_300", "b1", "g1", null, null, "123456",
                Constants.LIVE_STATUS_LIVE, "pc1", ON, null, null);

        assertTrue(store.claim(launched, Duration.ofHours(25)).block());
        RtsSessionRecord read = store.find("do_100", "do_300", "b1", "g1").block();

        assertEquals("123456", read.rtsCode());
        assertEquals(Constants.LIVE_STATUS_LIVE, read.liveStatus());
        assertEquals("pc1", read.launchedBy());
        assertEquals(ON, read.launchedOn());
    }
}
