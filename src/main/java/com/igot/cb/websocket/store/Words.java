package com.igot.cb.websocket.store;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Word cloud words, counted live the same way as in the reports (ReportBuilder.normalisedWord / wordKey). A learner's
 * words are kept as they typed them, only the spaces tidied; the cloud counts them with case ignored, each word once
 * per learner, and shows each as first written: "Seva", "seva" and " SEVA " are one word, shown as "Seva" when that
 * came first.
 */
public final class Words {

    private static final Pattern INNER_SPACES = Pattern.compile("\\s+", Pattern.UNICODE_CHARACTER_CLASS);
    /** Field prefix in the push's counts hash: w:{key} -> the word as first written. */
    static final String SHOWN_PREFIX = "w:";

    private Words() {
    }

    /** As typed, with outer spaces removed and inner runs of spaces made one. */
    public static String tidy(String word) {
        return INNER_SPACES.matcher(word.strip()).replaceAll(" ");
    }

    /** How two words are compared: tidied and case ignored. */
    static String key(String word) {
        return tidy(word).toLowerCase(Locale.ROOT);
    }

    /** A learner's words for the submit script: key, as written, key, as written, … (each word once). */
    static String forCount(List<String> words, String separator) {
        Map<String, String> distinct = new LinkedHashMap<>();
        words.forEach(w -> distinct.putIfAbsent(key(w), tidy(w)));
        List<String> parts = new ArrayList<>();
        distinct.forEach((k, shown) -> {
            parts.add(k);
            parts.add(shown);
        });
        return String.join(separator, parts);
    }

    /** The top words [[key, count]] as shown: each word as first written (the key itself if that is unknown). */
    static List<List<Object>> shown(List<List<Object>> top, Map<String, String> counts) {
        return top.stream().map(t -> List.of(counts.getOrDefault(SHOWN_PREFIX + t.get(0), (String) t.get(0)), t.get(1)))
                .toList();
    }
}
