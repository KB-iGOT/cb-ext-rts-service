package com.igot.cb.rtsapi.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.CoordinatorClient;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.model.SearchGroupBody;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer;
import com.igot.cb.rtsapi.search.QuestionGroupSearch;
import com.igot.cb.rtsapi.support.IdGenerator;
import com.igot.cb.rtsapi.validation.QuestionGroupValidator;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/** #2 Read and #6 Search read the program through the cached client; changes (delete) read it fresh. */
class QuestionGroupServiceProgramCacheTest {

    private static final String PROGRAM_ID = "do_100";
    private static final String SESSION_ID = "do_300";
    private static final String GROUP_ID = "do_900";
    private static final RequestUser USER = new RequestUser("u1", "User", List.of("PROGRAM_COORDINATOR"), "token");

    private final AtomicInteger freshCalls = new AtomicInteger();
    private final AtomicInteger cachedCalls = new AtomicInteger();
    private QuestionGroupService service;

    @BeforeEach
    void setUp() {
        RtsApiSettings settings = TestSettings.settings();
        ProgramClient fresh = (programId, sessionId) -> {
            freshCalls.incrementAndGet();
            return Mono.empty();
        };
        ProgramClient cached = (programId, sessionId) -> {
            cachedCalls.incrementAndGet();
            return Mono.empty();
        };
        service = new QuestionGroupService(new QuestionGroupValidator(settings), fresh, cached,
                new AccessPolicy(settings), mock(QuestionGroupRepositoryImpl.class), mock(QuestionGroupIndexer.class),
                mock(QuestionGroupSearch.class), new IdGenerator(), new ObjectMapper(), settings,
                mock(CoordinatorClient.class), mock(BatchRepositoryImpl.class), mock(SourceResolver.class),
                mock(RtsSessionRepositoryImpl.class));
    }

    @Test
    void readUsesTheCachedProgram() {
        service.read(USER, PROGRAM_ID, SESSION_ID, null, GROUP_ID).onErrorComplete().block(Duration.ofSeconds(5));
        assertEquals(1, cachedCalls.get());
        assertEquals(0, freshCalls.get());
    }

    @Test
    void searchUsesTheCachedProgram() {
        service.search(USER, new SearchGroupBody.Request(PROGRAM_ID, null, null, null)).onErrorComplete()
                .block(Duration.ofSeconds(5));
        assertEquals(1, cachedCalls.get());
        assertEquals(0, freshCalls.get());
    }

    @Test
    void deleteReadsTheProgramFresh() {
        service.delete(USER, PROGRAM_ID, SESSION_ID, GROUP_ID).onErrorComplete().block(Duration.ofSeconds(5));
        assertEquals(0, cachedCalls.get());
        assertEquals(1, freshCalls.get());
    }
}
