package com.igot.cb.rtsapi.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

/** The content reads against a local HTTP server: path, fields, not found, retired, errors. */
class ContentServiceProgramClientTest {

    static final ObjectMapper MAPPER = new ObjectMapper();
    static final String PROGRAM = "{\"result\":{\"content\":{\"identifier\":\"do_100\",\"status\":\"Live\","
            + "\"createdBy\":\"cc1\",\"childNodes\":[\"do_300\"]}}}";
    static final String SESSION = "{\"result\":{\"content\":{\"identifier\":\"do_300\",\"status\":\"Draft\","
            + "\"primaryCategory\":\"Offline Session\",\"sessionResources\":[{\"identifier\":\"r1\"}]}}}";
    static final String RETIRED = "{\"result\":{\"content\":{\"identifier\":\"do_500\",\"status\":\"Retired\"}}}";
    static final String OTHER = "{\"result\":{\"content\":{\"identifier\":\"do_x\"}}}";

    HttpServer server;
    final List<String> requests = new CopyOnWriteArrayList<>();
    final Map<String, Object[]> answers = Map.of(
            "/content/v4/read/do_100", new Object[] {200, PROGRAM},
            "/content/v4/read/do_300", new Object[] {200, SESSION},
            "/content/v4/read/do_500", new Object[] {200, RETIRED},
            "/content/v4/read/do_600", new Object[] {200, OTHER},
            "/content/v4/read/do_700", new Object[] {500, "{}"});
    ContentServiceProgramClient client;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requests.add(exchange.getRequestURI().toString());
            Object[] a = answers.getOrDefault(exchange.getRequestURI().getPath(), new Object[] {404, "{}"});
            byte[] body = ((String) a[1]).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders((Integer) a[0], body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        RtsApiSettings settings = mock(RtsApiSettings.class);
        when(settings.contentService()).thenReturn(new RtsApiSettings.ContentService(
                "http://127.0.0.1:" + server.getAddress().getPort(), "/content/v4/read/{id}", Duration.ofSeconds(2),
                1 << 20));
        client = new ContentServiceProgramClient(settings, MAPPER);
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void readsTheProgramAndTheSessionWithOnlyTheNeededFieldsAndNoEditMode() {
        ProgramView p = client.readProgram("do_100", "do_300").block();
        assertTrue(p.isCreator("cc1"));
        assertEquals(1, p.findOfflineSession("do_300").orElseThrow().resourceCount(), "a draft session is read too");
        assertEquals(2, requests.size());
        assertTrue(requests.get(0).startsWith("/content/v4/read/do_100?fields="), requests.get(0));
        assertTrue(requests.get(0).contains("childNodes") && requests.get(0).contains("batchSettings"));
        assertTrue(requests.get(1).startsWith("/content/v4/read/do_300?fields="), requests.get(1));
        assertTrue(requests.get(1).contains("sessionResources"));
        assertTrue(requests.stream().noneMatch(r -> r.contains("mode=edit") || r.contains("hierarchy")));
    }

    @Test
    void programOnlyReadsNoSession() {
        client.readProgram("do_100").block();
        assertEquals(1, requests.size());
    }

    @Test
    void unknownRetiredOrMismatchedProgramIsNotFound() {
        for (String id : List.of("do_404", "do_500", "do_600")) {
            Mono<ProgramView> read = client.readProgram(id);
            RtsApiException e = assertThrows(RtsApiException.class, read::block, id);
            assertEquals("RTS_NOT_FOUND", e.code(), id);
        }
    }

    @Test
    void aServerErrorIsTryAgain() {
        Mono<ProgramView> read = client.readProgram("do_700");
        RtsApiException e = assertThrows(RtsApiException.class, read::block);
        assertEquals("RTS_TRY_AGAIN", e.code());
    }

    @Test
    void aMissingSessionIsEmpty() {
        assertTrue(client.readSessionContent("do_404").blockOptional().isEmpty());
    }
}
