package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Mono;

/** rts_session_link writes are plain (no IF NOT EXISTS / IF live_status): Redis decides who writes. */
class RtsSessionRepositoryImplTest {

    static final Instant ON = Instant.parse("2026-12-15T05:00:00Z");
    final CassandraOperation cassandra = mock(CassandraOperation.class);
    final RtsSessionRepositoryImpl repository = new RtsSessionRepositoryImpl(cassandra, TestSettings.settings());

    @Test
    @SuppressWarnings("unchecked")
    void theLaunchIsAPlainInsert() {
        ArgumentCaptor<Map<String, Object>> row = ArgumentCaptor.forClass(Map.class);
        when(cassandra.insertRecord(anyString(), eq(Constants.TABLE_RTS_SESSION_LINK), row.capture()))
                .thenReturn(Mono.empty());
        repository.insertRtsSession(new RtsSessionRecord("do_100", "do_300", "b1", "g1", "do_900", "do_901", "482913", "LIVE",
                "pc1", ON, null, null)).block();
        assertEquals("482913", row.getValue().get(Constants.RTS_CODE));
        assertEquals("LIVE", row.getValue().get(Constants.LIVE_STATUS));
        assertEquals("do_900", row.getValue().get(Constants.SOURCE_PROGRAM_ID));
        assertEquals(ON, row.getValue().get(Constants.LAUNCHED_ON));
        verify(cassandra).insertRecord(anyString(), eq(Constants.TABLE_RTS_SESSION_LINK), anyMap());
        verifyNoMoreInteractions(cassandra);
    }

    @Test
    @SuppressWarnings("unchecked")
    void theEndIsAPlainUpdateByTheFullKey() {
        ArgumentCaptor<Map<String, Object>> set = ArgumentCaptor.forClass(Map.class);
        ArgumentCaptor<Map<String, Object>> key = ArgumentCaptor.forClass(Map.class);
        when(cassandra.updateRecord(anyString(), eq(Constants.TABLE_RTS_SESSION_LINK), set.capture(), key.capture()))
                .thenReturn(Mono.just(Map.of()));
        repository.endRtsSession("do_100", "do_300", "b1", "g1",
                new RtsSessionRepositoryImpl.RunEnd(null, ON, "COORDINATOR_LEFT", 4)).block();
        assertEquals("ENDED", set.getValue().get(Constants.LIVE_STATUS));
        assertNull(set.getValue().get(Constants.ENDED_BY));
        assertEquals(4, set.getValue().get(Constants.JOINED_COUNT));
        assertEquals(Map.of(Constants.PROGRAM_ID, "do_100", Constants.SESSION_ID, "do_300", Constants.BATCH_ID, "b1",
                Constants.GROUP_ID, "g1"), key.getValue());
        verify(cassandra).updateRecord(anyString(), eq(Constants.TABLE_RTS_SESSION_LINK), anyMap(), anyMap());
        verifyNoMoreInteractions(cassandra);
    }
}
