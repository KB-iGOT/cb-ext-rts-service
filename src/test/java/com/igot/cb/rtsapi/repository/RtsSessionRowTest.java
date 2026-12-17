package com.igot.cb.rtsapi.repository;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** One rts_session_link row: written from the record at launch, read back by its full key into the record. */
class RtsSessionRowTest {

    static final Instant ON = Instant.parse("2026-12-15T05:00:00Z");
    final CassandraOperation cassandra = mock(CassandraOperation.class);
    final RtsSessionRepositoryImpl repository = new RtsSessionRepositoryImpl(cassandra, TestSettings.settings());

    @Test
    @SuppressWarnings("unchecked")
    void findReadsOneRowByTheFullKeyAndMapsItsColumns() {
        Map<String, Object> row = new HashMap<>();
        row.put(Constants.PROGRAM_ID, "do_100");
        row.put(Constants.SESSION_ID, "do_300");
        row.put(Constants.BATCH_ID, "b1");
        row.put(Constants.GROUP_ID, "g1");
        row.put(Constants.SOURCE_PROGRAM_ID, "do_900");
        row.put(Constants.SOURCE_SESSION_ID, "do_901");
        row.put(Constants.RTS_CODE, "482913");
        row.put(Constants.LIVE_STATUS, "ENDED");
        row.put(Constants.LAUNCHED_BY, "pc1");
        row.put(Constants.LAUNCHED_ON, ON);
        row.put(Constants.ENDED_ON, ON.plusSeconds(600));
        row.put(Constants.END_REASON, "ENDED_BY_COORDINATOR");
        ArgumentCaptor<Map<String, Object>> key = ArgumentCaptor.forClass(Map.class);
        when(cassandra.getRecordsByProperties(anyString(), eq(Constants.TABLE_RTS_SESSION_LINK), key.capture(),
                anyList(), anyInt())).thenReturn(Flux.just(row));

        RtsSessionRecord found = repository.findRtsSession("do_100", "do_300", "b1", "g1").block();

        assertEquals(Map.of(Constants.PROGRAM_ID, "do_100", Constants.SESSION_ID, "do_300", Constants.BATCH_ID, "b1",
                Constants.GROUP_ID, "g1"), key.getValue());
        assertEquals("482913", found.rtsCode());
        assertEquals("ENDED", found.liveStatus());
        assertEquals("do_900", found.sourceProgramId());
        assertEquals("pc1", found.launchedBy());
        assertEquals(ON, found.launchedOn());
        assertEquals("ENDED_BY_COORDINATOR", found.endReason());
    }

    @Test
    @SuppressWarnings("unchecked")
    void theLaunchRowCarriesTheCodeSourceAndWhoLaunchedIt() {
        ArgumentCaptor<Map<String, Object>> row = ArgumentCaptor.forClass(Map.class);
        when(cassandra.insertRecord(anyString(), eq(Constants.TABLE_RTS_SESSION_LINK), row.capture()))
                .thenReturn(Mono.empty());
        repository.insertRtsSession(new RtsSessionRecord("do_100", "do_300", "b1", "g1", null, null, "123456",
                "LIVE", "pc1", ON, null, null)).block();
        Map<String, Object> written = row.getValue();
        assertEquals("do_100", written.get(Constants.PROGRAM_ID));
        assertEquals("b1", written.get(Constants.BATCH_ID));
        assertEquals("123456", written.get(Constants.RTS_CODE));
        assertEquals(Constants.STATUS_ACTIVE, written.get(Constants.STATUS));
        assertEquals("pc1", written.get(Constants.ADDED_BY));
        assertEquals("pc1", written.get(Constants.UPDATED_BY));
        assertEquals(ON, written.get(Constants.UPDATED_ON));
        assertNull(written.get(Constants.SOURCE_PROGRAM_ID), "a group of this program has no source");
    }

    @Test
    void noRowIsEmpty() {
        when(cassandra.getRecordsByProperties(anyString(), anyString(), anyMap(),
                anyList(), anyInt())).thenReturn(Flux.empty());
        assertNull(repository.findRtsSession("do_100", "do_300", "b1", "g1").block());
    }

    @Test
    void theRecordKeepsAnEmptySourceForAGroupOfThisProgram() {
        RtsSessionRecord r = RtsSessionRepositoryImpl.toLaunch(Map.of(Constants.PROGRAM_ID, "do_100",
                Constants.LIVE_STATUS, "LIVE"));
        assertNull(r.sourceProgramId());
        assertEquals(Constants.LIVE_STATUS_LIVE, r.liveStatus());
    }
}
