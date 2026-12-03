package com.igot.cb.websocket.store;

import com.igot.cb.websocket.core.Frames;
import java.util.List;
import java.util.Map;

/** Result bodies for RESULTS_SHOWN / LIVE_RESULTS, the same shape from either store. */
final class Results {

    static final int TOP_WORDS = 30;

    private Results() {
    }

    /** counts: option id -> learners who chose it, in the question's option order (MULTI counts add up to more). */
    static Map<String, Object> choice(String pushId, long total, Map<String, Long> counts) {
        return Frames.map("pushId", pushId, "total", total, "counts", counts);
    }

    static Map<String, Object> words(String pushId, long total, List<List<Object>> top) {
        return Frames.map("pushId", pushId, "total", total, "top", top);
    }

    static Map<String, Object> text(String pushId, long total) {
        return Frames.map("pushId", pushId, "total", total);
    }
}
