package com.igot.cb.websocket.store;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Word cloud words counted live as the reports count them: case and spaces ignored, shown as first written. */
class WordsTest {

    @Test
    void wordsAreKeptAsTypedAndComparedWithCaseAndSpacesIgnored() {
        assertEquals("New Delhi", Words.tidy("  New \t  Delhi "));
        assertEquals("new delhi", Words.key("New  DELHI"));
    }

    @Test
    void eachWordOnceForTheCountWithTheWayItWasWritten() {
        assertEquals("seva|Seva|new delhi|New Delhi",
                Words.forCount(List.of("Seva", " seva ", "New   Delhi"), "|"));
    }

    @Test
    void topWordsShownAsFirstWritten() {
        List<List<Object>> top = List.of(List.of("seva", 2L), List.of("dhairya", 1L));
        assertEquals(List.of(List.of("Seva", 2L), List.of("dhairya", 1L)),
                Words.shown(top, Map.of("w:seva", "Seva", "total", "3")), "the key when the first writing is unknown");
    }
}
