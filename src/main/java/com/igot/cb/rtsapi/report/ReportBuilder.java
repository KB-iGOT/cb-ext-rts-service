package com.igot.cb.rtsapi.report;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.model.QuestionType;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The reports of one ended run. Two CSV files in the layout of the sample reports (Sample_ars_…_respondents.csv and
 * sample_ars_…_question_results.csv), downloaded one at a time:
 * <ul>
 * <li>respondents: one row per learner per question; several options or words in one cell joined with " | ";
 * Is correct Yes / No for graded questions, blank for polls; Timestamp in IST (yyyy-MM-ddTHH:mm:ss).</li>
 * <li>question results: per question one row per option (by responses, most first), per word of a word cloud, or one
 * row for an open-ended question; Share % = responses of the row ÷ learners who answered the question (for a word
 * cloud: ÷ all words given), rounded.</li>
 * </ul>
 * UTF-8 with a BOM (written first, rows encoded straight after it), so Excel shows Hindi and other scripts
 * correctly. Cells that a spreadsheet would run as a formula (starting with = + - @) are prefixed with ' (learners'
 * answers and names are free text).
 *
 * <p>And, for the Reports tab, the same counts as JSON ({@link #summary}) and the learners behind one option, word
 * or question ({@link #respondents}).
 */
public final class ReportBuilder {

    private static final Logger log = LoggerFactory.getLogger(ReportBuilder.class);

    static final String[] RESPONDENTS_HEADER = {"Program Name", "Program ID", "Batch ID", "User ID", "Participant",
            "Q no", "Question", "Type", "Mode", "Response", "Is correct", "Timestamp"};
    static final String[] QUESTION_RESULTS_HEADER = {"Batch ID", "Q no", "Question", "Type", "Mode",
            "Answer / option", "Responses", "Share %", "Is correct"};
    static final String MULTI_SEPARATOR = " | ";
    static final String FREE_TEXT_ROW = "(free text - see respondents file)";
    static final String NO_RESPONSES_ROW = "(no responses)";
    static final String YES = "Yes";
    static final String NO = "No";
    private static final java.util.regex.Pattern INNER_SPACES =
            java.util.regex.Pattern.compile("\\s+", java.util.regex.Pattern.UNICODE_CHARACTER_CLASS);
    private static final byte[] BOM = {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF};
    private static final DateTimeFormatter TIMESTAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

    /** What the report is about: shown in the first columns. */
    public record Run(String programName, String programId, String batchId) {
    }

    /** One option of a choice question: label = its text, else its image URL, else its id (for the CSVs). */
    public record Option(String id, String label, String text, String imageUrl) {
    }

    /**
     * One question of the interaction, in deck order (no = 1, 2, …). mode: GRADED / POLL (null for open-ended and word
     * cloud). correctOptionIds: graded choice questions only.
     */
    public record Question(int no, UUID questionId, QuestionType type, String mode, String text, String imageUrl,
            List<Option> options, Set<String> correctOptionIds) {

        /** A, B, … in deck order (the id itself if it is not one of the options). */
        String letter(String optionId) {
            for (int i = 0; i < options.size(); i++) {
                if (options.get(i).id().equals(optionId)) {
                    return i < 26 ? String.valueOf((char) ('A' + i)) : String.valueOf(i + 1);
                }
            }
            return optionId;
        }
    }

    /** One saved answer (a row of rts_response). answer: the JSON as saved ({"choice":[..]} | {"text":..} | {"words":[..]}). */
    public record Answer(UUID questionId, String userId, String name, String answer, Boolean isCorrect,
            Instant answeredOn) {
    }

    private final ObjectMapper mapper;

    public ReportBuilder(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    // ---------------------------------------------------------------- respondents

    /** One row per learner per question, by question, then by when they answered. */
    public byte[] respondentsCsv(Run run, List<Question> questions, List<Answer> answers) {
        Map<UUID, Question> byId = byId(questions);
        List<Parsed> rows = new ArrayList<>();
        for (Answer a : answers) {
            Question q = byId.get(a.questionId());
            if (q == null) {
                log.warn("Report: answer to question {} that is not in the interaction skipped", a.questionId());
                continue;
            }
            rows.add(parse(q, a));
        }
        rows.sort(Comparator.comparingInt((Parsed p) -> p.question().no())
                .thenComparing(p -> p.answer().answeredOn(), Comparator.nullsLast(Comparator.naturalOrder()))
                .thenComparing(p -> p.answer().userId()));
        Csv csv = new Csv();
        csv.row((Object[]) RESPONDENTS_HEADER);
        for (Parsed p : rows) {
            Question q = p.question();
            Answer a = p.answer();
            csv.row(run.programName(), run.programId(), run.batchId(), a.userId(), a.name(), q.no(), q.text(),
                    typeLabel(q.type()), modeLabel(q.mode()), responseText(q, p), correctText(q, p),
                    timestamp(a.answeredOn()));
        }
        return csv.bytes();
    }

    // ---------------------------------------------------------------- question results

    /** Per question, the totals of each option / word (or the count of open-ended answers). */
    public byte[] questionResultsCsv(Run run, List<Question> questions, List<Answer> answers) {
        Map<UUID, List<Parsed>> byQuestion = group(questions, answers);
        Csv csv = new Csv();
        csv.row((Object[]) QUESTION_RESULTS_HEADER);
        for (Question q : questions) {
            List<Parsed> given = byQuestion.getOrDefault(q.questionId(), List.of());
            int responses = learners(given);
            switch (q.type()) {
                case SINGLE, MULTI -> optionRows(csv, run, q, given, responses);
                case WORD_CLOUD -> wordRows(csv, run, q, given);
                case TEXT -> csv.row(run.batchId(), q.no(), q.text(), typeLabel(q.type()), modeLabel(q.mode()),
                        FREE_TEXT_ROW, responses, responses > 0 ? 100 : 0, "");
            }
        }
        return csv.bytes();
    }

    /** One row per option, most chosen first (ties in deck order); every option, also those nobody chose. */
    private void optionRows(Csv csv, Run run, Question q, List<Parsed> given, int responses) {
        Map<String, Integer> counts = optionCounts(given);
        List<Option> options = new ArrayList<>(q.options());
        options.sort(Comparator.comparingInt((Option o) -> -counts.getOrDefault(o.id(), 0)));
        boolean graded = graded(q);
        for (Option o : options) {
            int count = counts.getOrDefault(o.id(), 0);
            csv.row(run.batchId(), q.no(), q.text(), typeLabel(q.type()), modeLabel(q.mode()), o.label(), count,
                    share(count, responses), graded ? (q.correctOptionIds().contains(o.id()) ? YES : NO) : "");
        }
    }

    /**
     * Every word given (none left out), counted once per learner, as {@link #wordKey} compares them; shown as first
     * written.
     * Share % = the word's count ÷ all words counted. Most given first, ties A-Z.
     */
    private void wordRows(Csv csv, Run run, Question q, List<Parsed> given) {
        WordCounts w = wordCounts(given);
        if (w.total() == 0) {
            csv.row(run.batchId(), q.no(), q.text(), typeLabel(q.type()), modeLabel(q.mode()), NO_RESPONSES_ROW, 0,
                    0, "");
            return;
        }
        w.sorted().forEach(e -> csv.row(run.batchId(), q.no(), q.text(), typeLabel(q.type()), modeLabel(q.mode()),
                w.shown().get(e.getKey()), e.getValue(), share(e.getValue(), w.total()), ""));
    }

    // ---------------------------------------------------------------- counting (shared by the CSVs and the JSON)

    private Map<UUID, List<Parsed>> group(List<Question> questions, List<Answer> answers) {
        Map<UUID, Question> byId = byId(questions);
        Map<UUID, List<Parsed>> byQuestion = new HashMap<>();
        for (Answer a : answers) {
            Question q = byId.get(a.questionId());
            if (q != null) {
                byQuestion.computeIfAbsent(q.questionId(), k -> new ArrayList<>()).add(parse(q, a));
            }
        }
        return byQuestion;
    }

    private static int learners(List<Parsed> given) {
        return (int) given.stream().map(p -> p.answer().userId()).distinct().count();
    }

    /** Learners per option (an option chosen twice by one learner counts once). */
    private static Map<String, Integer> optionCounts(List<Parsed> given) {
        Map<String, Integer> counts = new HashMap<>();
        for (Parsed p : given) {
            for (String id : new LinkedHashSet<>(p.choice())) {
                counts.merge(id, 1, Integer::sum);
            }
        }
        return counts;
    }

    /** Word (lower case) → learners who gave it; shown = as first written; total = all words counted. */
    private record WordCounts(Map<String, Integer> counts, Map<String, String> shown, int total) {

        /** Most given first, ties A-Z. */
        java.util.stream.Stream<Map.Entry<String, Integer>> sorted() {
            return counts.entrySet().stream().sorted(Map.Entry.<String, Integer>comparingByValue().reversed()
                    .thenComparing(Map.Entry.comparingByKey()));
        }
    }

    private static WordCounts wordCounts(List<Parsed> given) {
        Map<String, Integer> counts = new HashMap<>();
        Map<String, String> shown = new HashMap<>();
        for (Parsed p : given) {
            Set<String> seen = new HashSet<>();
            for (String w : p.words()) {
                String key = wordKey(w);
                if (!key.isEmpty() && seen.add(key)) {
                    counts.merge(key, 1, Integer::sum);
                    shown.putIfAbsent(key, w);
                }
            }
        }
        return new WordCounts(counts, shown, counts.values().stream().mapToInt(Integer::intValue).sum());
    }

    // ---------------------------------------------------------------- Reports tab (JSON)

    /**
     * The question cards of the Reports tab, in deck order. Every card: questionNo, questionId, text, imageUrl, type,
     * mode, responseCount (learners who answered). Graded choice: correctCount, correctPercent (chosen options exactly
     * the correct ones). Choice: every option in deck order with correct, count, percent (of responseCount; for
     * multiple choice they can add up to more than 100). Word cloud: every word (once per learner, compared as {@link #wordKey}) with
     * count and percent (of all words), most given first. Open-ended: the answers with the learner, oldest first.
     */
    public List<Map<String, Object>> summary(List<Question> questions, List<Answer> answers,
            Function<Instant, String> time) {
        Map<UUID, List<Parsed>> byQuestion = group(questions, answers);
        List<Map<String, Object>> cards = new ArrayList<>();
        for (Question q : questions) {
            List<Parsed> given = byQuestion.getOrDefault(q.questionId(), List.of());
            int responses = learners(given);
            Map<String, Object> card = card(q);
            card.put(Constants.KEY_RESPONSE_COUNT, responses);
            switch (q.type()) {
                case SINGLE, MULTI -> {
                    if (graded(q)) {
                        int correct = (int) given.stream().filter(p -> correct(q, p)).count();
                        card.put(Constants.KEY_CORRECT_COUNT, correct);
                        card.put(Constants.KEY_CORRECT_PERCENT, share(correct, responses));
                        card.put(Constants.KEY_INCORRECT_COUNT, responses - correct);
                    }
                    Map<String, Integer> counts = optionCounts(given);
                    List<Map<String, Object>> options = new ArrayList<>();
                    for (Option o : q.options()) {
                        int count = counts.getOrDefault(o.id(), 0);
                        Map<String, Object> m = option(q, o);
                        m.put(Constants.KEY_COUNT, count);
                        m.put(Constants.KEY_PERCENT, share(count, responses));
                        options.add(m);
                    }
                    card.put(Constants.KEY_OPTIONS, options);
                }
                case WORD_CLOUD -> {
                    WordCounts w = wordCounts(given);
                    List<Map<String, Object>> words = new ArrayList<>();
                    w.sorted().forEach(e -> {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put(Constants.KEY_WORD, w.shown().get(e.getKey()));
                        m.put(Constants.KEY_COUNT, e.getValue());
                        m.put(Constants.KEY_PERCENT, share(e.getValue(), w.total()));
                        words.add(m);
                    });
                    card.put(Constants.KEY_REPORT_WORDS, words);
                }
                case TEXT -> {
                    List<Map<String, Object>> texts = new ArrayList<>();
                    for (Parsed p : byTime(given)) {
                        Map<String, Object> m = learner(p, time);
                        m.put(Constants.KEY_TEXT, p.text() == null ? "" : p.text());
                        texts.add(m);
                    }
                    card.put(Constants.KEY_TEXT_ANSWERS, texts);
                }
            }
            cards.add(card);
        }
        return cards;
    }

    /** Distinct learners with at least one answer to the interaction. */
    public static int responders(List<Answer> answers) {
        return (int) answers.stream().map(Answer::userId).distinct().count();
    }

    /**
     * "Who responded" of one question card, oldest answer first.
     * <ul>
     * <li>Choice questions (single and multiple choice, graded or poll): responderGroups, one per option in deck order, every
     * option also when nobody chose it: {optionId, label, text, imageUrl, correct, count, respondents}. A learner of a
     * multiple choice question is in the group of each option they chose. With optionId only that option's group.
     * Graded: correctOptionIds.</li>
     * <li>Word cloud and open-ended: respondents (with word only those who gave that word, compared as
     * {@link #wordKey}).</li>
     * </ul>
     * Each learner with their answer (choice: the options chosen with their letter; words; or text) and, for graded
     * questions, isCorrect. count: the learners listed (once each).
     */
    public Map<String, Object> respondents(Question q, List<Answer> answers, String optionId, String word,
            Function<Instant, String> time) {
        List<Parsed> given = byTime(group(List.of(q), answers).getOrDefault(q.questionId(), List.of()));
        Map<String, Object> result = card(q);
        result.put(Constants.KEY_RESPONSE_COUNT, learners(given));
        if (q.type().isChoice()) {
            choiceRespondents(result, q, given, optionId, time);
        } else {
            listRespondents(result, q, given, word, time);
        }
        return result;
    }

    /** Choice questions: responderGroups, one per option (only optionId's when given); count = learners listed. */
    private void choiceRespondents(Map<String, Object> result, Question q, List<Parsed> given, String optionId,
            Function<Instant, String> time) {
        if (graded(q)) {
            result.put(Constants.KEY_CORRECT_OPTION_IDS, q.options().stream().map(Option::id)
                    .filter(q.correctOptionIds()::contains).toList());
        }
        if (optionId != null) {
            result.put(Constants.KEY_OPTION_ID, optionId);
        }
        Set<String> listed = new HashSet<>();
        List<Map<String, Object>> groups = new ArrayList<>();
        for (Option o : q.options()) {
            if (optionId == null || optionId.equals(o.id())) {
                List<Parsed> chose = given.stream().filter(p -> p.choice().contains(o.id())).toList();
                chose.forEach(p -> listed.add(p.answer().userId()));
                groups.add(optionGroup(q, o, chose.stream().map(p -> respondent(q, p, time)).toList()));
            }
        }
        result.put(Constants.KEY_COUNT, listed.size());
        result.put(Constants.KEY_RESPONDER_GROUPS, groups);
    }

    /** One option's group: {optionId, label, text, imageUrl, correct, count, respondents}. */
    private static Map<String, Object> optionGroup(Question q, Option o, List<Map<String, Object>> people) {
        Map<String, Object> g = new LinkedHashMap<>();
        g.put(Constants.KEY_OPTION_ID, o.id());
        g.putAll(option(q, o));
        g.remove(Constants.KEY_ID);
        g.put(Constants.KEY_COUNT, people.size());
        g.put(Constants.KEY_RESPONDENTS, people);
        return g;
    }

    /** Word cloud and open-ended: one respondents list (with word only those who gave it). */
    private void listRespondents(Map<String, Object> result, Question q, List<Parsed> given, String word,
            Function<Instant, String> time) {
        String key = word == null ? null : wordKey(word);
        List<Map<String, Object>> people = given.stream()
                .filter(p -> key == null || p.words().stream().anyMatch(w -> wordKey(w).equals(key)))
                .map(p -> respondent(q, p, time))
                .toList();
        if (word != null) {
            result.put(Constants.KEY_WORD, normalisedWord(word));
        }
        result.put(Constants.KEY_COUNT, people.size());
        result.put(Constants.KEY_RESPONDENTS, people);
    }

    /** One learner of "Who responded": who, when, their answer and, graded, isCorrect. */
    private Map<String, Object> respondent(Question q, Parsed p, Function<Instant, String> time) {
        Map<String, Object> m = learner(p, time);
        switch (q.type()) {
            case SINGLE, MULTI -> {
                Map<String, Option> options = new HashMap<>();
                q.options().forEach(o -> options.put(o.id(), o));
                List<Map<String, Object>> chosen = new ArrayList<>();
                for (String id : new LinkedHashSet<>(p.choice())) {
                    Option o = options.get(id);
                    Map<String, Object> c = new LinkedHashMap<>();
                    c.put(Constants.KEY_ID, id);
                    c.put(Constants.KEY_LABEL, q.letter(id));
                    c.put(Constants.KEY_TEXT, o == null ? id : o.text());
                    chosen.add(c);
                }
                m.put(Constants.KEY_REPORT_CHOICE, chosen);
            }
            case WORD_CLOUD -> m.put(Constants.KEY_REPORT_WORDS, p.words());
            case TEXT -> m.put(Constants.KEY_TEXT, p.text() == null ? "" : p.text());
        }
        if (graded(q)) {
            m.put(Constants.KEY_IS_CORRECT, correct(q, p));
        }
        return m;
    }

    /** An option as the report JSON shows it: id, label (A, B, …), text, imageUrl, correct (graded, else null). */
    private static Map<String, Object> option(Question q, Option o) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_ID, o.id());
        m.put(Constants.KEY_LABEL, q.letter(o.id()));
        m.put(Constants.KEY_TEXT, o.text());
        m.put(Constants.KEY_IMAGE_URL, o.imageUrl());
        m.put(Constants.KEY_CORRECT, graded(q) ? q.correctOptionIds().contains(o.id()) : null);
        return m;
    }

    private static Map<String, Object> card(Question q) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_QUESTION_NO, q.no());
        m.put(Constants.KEY_QUESTION_ID, q.questionId().toString());
        m.put(Constants.KEY_TEXT, q.text());
        m.put(Constants.KEY_QUESTION_IMAGE_URL, q.imageUrl());
        m.put(Constants.KEY_TYPE, q.type().name());
        m.put(Constants.KEY_MODE, q.mode());
        return m;
    }

    private static Map<String, Object> learner(Parsed p, Function<Instant, String> time) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_USER_ID, p.answer().userId());
        m.put(Constants.KEY_NAME, p.answer().name());
        m.put(Constants.KEY_ANSWERED_ON, p.answer().answeredOn() == null ? null : time.apply(p.answer().answeredOn()));
        return m;
    }

    private static List<Parsed> byTime(List<Parsed> given) {
        List<Parsed> sorted = new ArrayList<>(given);
        sorted.sort(Comparator.comparing((Parsed p) -> p.answer().answeredOn(),
                Comparator.nullsLast(Comparator.naturalOrder())).thenComparing(p -> p.answer().userId()));
        return sorted;
    }

    /** A value safe in a file name (letters, digits, _ - .); anything else becomes _. */
    public static String fileNamePart(String value) {
        return value == null ? "" : value.replaceAll("[^A-Za-z0-9_.-]", "_");
    }

    // ---------------------------------------------------------------- one answer

    /** An answer read once: the options chosen, the words, or the text. */
    private record Parsed(Question question, Answer answer, List<String> choice, List<String> words, String text) {
    }

    private Parsed parse(Question q, Answer a) {
        List<String> choice = new ArrayList<>();
        List<String> words = new ArrayList<>();
        String text = null;
        JsonNode n;
        try {
            n = a.answer() == null ? null : mapper.readTree(a.answer());
        } catch (IOException e) {
            log.warn("Report: answer of {} to question {} could not be read", a.userId(), a.questionId());
            n = null;
        }
        if (n != null) {
            n.path(Constants.KEY_REPORT_CHOICE).forEach(c -> choice.add(c.asText("")));
            n.path(Constants.KEY_REPORT_WORDS).forEach(w -> {
                String t = normalisedWord(w.asText(""));
                if (!t.isEmpty()) {
                    words.add(t);
                }
            });
            JsonNode t = n.get(Constants.KEY_TEXT);
            text = t == null || t.isNull() ? null : t.asText();
        }
        return new Parsed(q, a, choice, words, text);
    }

    private static String responseText(Question q, Parsed p) {
        return switch (q.type()) {
            case SINGLE, MULTI -> {
                Map<String, String> labels = new HashMap<>();
                q.options().forEach(o -> labels.put(o.id(), o.label()));
                yield String.join(MULTI_SEPARATOR, p.choice().stream().map(id -> labels.getOrDefault(id, id)).toList());
            }
            case WORD_CLOUD -> String.join(MULTI_SEPARATOR, p.words());
            case TEXT -> p.text() == null ? "" : p.text();
        };
    }

    /** Yes / No for graded questions (as saved; worked out from the options if it was not saved), blank for polls. */
    private static String correctText(Question q, Parsed p) {
        if (!graded(q)) {
            return "";
        }
        return correct(q, p) ? YES : NO;
    }

    /** As saved (is_correct); worked out from the correct options when it was not saved. */
    private static boolean correct(Question q, Parsed p) {
        Boolean saved = p.answer().isCorrect();
        return saved != null ? saved
                : !q.correctOptionIds().isEmpty() && new HashSet<>(p.choice()).equals(q.correctOptionIds());
    }

    private static boolean graded(Question q) {
        return Constants.MODE_GRADED.equals(q.mode()) && q.type().isChoice();
    }

    /** A word as given, tidied: spaces at the ends dropped, and any run of spaces inside (tabs too) made one space. */
    static String normalisedWord(String word) {
        return INNER_SPACES.matcher(word.strip()).replaceAll(" ");
    }

    /** How two words are compared: tidied (normalisedWord) and case ignored, so "New  Delhi" = "new delhi". */
    static String wordKey(String word) {
        return normalisedWord(word).toLowerCase(Locale.ROOT);
    }

    static String typeLabel(QuestionType type) {
        return switch (type) {
            case SINGLE -> "Single choice";
            case MULTI -> "Multiple choice";
            case WORD_CLOUD -> "Word cloud";
            case TEXT -> "Open-ended";
        };
    }

    /** Graded / Poll; open-ended and word cloud questions have no mode and are polls. */
    static String modeLabel(String mode) {
        return Constants.MODE_GRADED.equals(mode) ? "Graded" : "Poll";
    }

    private static int share(int count, int of) {
        return of == 0 ? 0 : (int) Math.round(count * 100.0 / of);
    }

    private static String timestamp(Instant when) {
        return when == null ? "" : LocalDateTime.ofInstant(when, Constants.BATCH_ZONE).format(TIMESTAMP);
    }

    private static Map<UUID, Question> byId(List<Question> questions) {
        Map<UUID, Question> m = new LinkedHashMap<>();
        questions.forEach(q -> m.put(q.questionId(), q));
        return m;
    }

    // ---------------------------------------------------------------- CSV

    /** RFC 4180 CSV (LF line ends, as the samples), UTF-8 with a BOM. */
    static final class Csv {

        /** The file: the BOM first, then the rows encoded straight into it (no second copy to put the BOM in front). */
        private final java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream(8192);
        private final java.io.Writer writer;

        Csv() {
            out.write(BOM, 0, BOM.length);
            writer = new java.io.BufferedWriter(new java.io.OutputStreamWriter(out, StandardCharsets.UTF_8));
        }

        void row(Object... cells) {
            try {
                for (int i = 0; i < cells.length; i++) {
                    if (i > 0) {
                        writer.write(',');
                    }
                    writer.write(cell(cells[i]));
                }
                writer.write('\n');
            } catch (java.io.IOException e) {
                // a ByteArrayOutputStream never fails
                throw new java.io.UncheckedIOException(e);
            }
        }

        byte[] bytes() {
            try {
                writer.flush();
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
            return out.toByteArray();
        }

        static String cell(Object value) {
            if (value == null) {
                return "";
            }
            if (value instanceof Number) {
                return value.toString();
            }
            String s = value.toString();
            if (!s.isEmpty() && "=+-@\t\r".indexOf(s.charAt(0)) >= 0) {
                s = "'" + s;
            }
            if (s.indexOf(',') >= 0 || s.indexOf('"') >= 0 || s.indexOf('\n') >= 0 || s.indexOf('\r') >= 0) {
                return '"' + s.replace("\"", "\"\"") + '"';
            }
            return s;
        }
    }
}
