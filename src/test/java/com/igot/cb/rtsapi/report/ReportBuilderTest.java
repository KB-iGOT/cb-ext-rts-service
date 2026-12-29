package com.igot.cb.rtsapi.report;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.model.QuestionType;
import com.igot.cb.rtsapi.report.ReportBuilder.Answer;
import com.igot.cb.rtsapi.report.ReportBuilder.Option;
import com.igot.cb.rtsapi.report.ReportBuilder.Question;
import com.igot.cb.rtsapi.report.ReportBuilder.Run;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** The two reports in the layout of the sample reports (respondents and question results). */
class ReportBuilderTest {

    static final ReportBuilder BUILDER = new ReportBuilder(new ObjectMapper());
    static final Run RUN = new Run("Karmayogi Kartavya Karyakram", "do_100", "KKK-RUR-022");
    static final UUID Q1 = UUID.fromString("11111111-0000-1000-8000-000000000001");
    static final UUID Q2 = UUID.fromString("11111111-0000-1000-8000-000000000002");
    static final UUID Q3 = UUID.fromString("11111111-0000-1000-8000-000000000003");
    static final UUID Q4 = UUID.fromString("11111111-0000-1000-8000-000000000004");
    static final UUID Q5 = UUID.fromString("11111111-0000-1000-8000-000000000005");
    /** 2026-11-12T11:00:07 IST */
    static final Instant T0 = Instant.parse("2026-11-12T05:30:07Z");

    static final List<Question> QUESTIONS = List.of(
            new Question(1, Q1, QuestionType.SINGLE, "GRADED", "Which is an Outer Fruit, for Seema?", null,
                    List.of(option("o1", "Inner peace of mind"), option("o2", "Wealth & resources")),
                    Set.of("o2")),
            new Question(2, Q2, QuestionType.MULTI, "GRADED", "Select all the Inner Fruits.", null,
                    List.of(option("a", "Peace of mind"), option("b", "Quiet satisfaction"),
                            option("c", "Material gain")), Set.of("a", "b")),
            new Question(3, Q3, QuestionType.SINGLE, "POLL", "How ready do you feel?", null,
                    List.of(option("r1", "Very ready"), option("r2", "Not yet")), Set.of()),
            new Question(4, Q4, QuestionType.WORD_CLOUD, null, "3 words?", null, List.of(), Set.of()),
            new Question(5, Q5, QuestionType.TEXT, null, "In one line?", null, List.of(), Set.of()));

    static Option option(String id, String text) {
        return new Option(id, text, text, null);
    }

    static List<Answer> answers() {
        List<Answer> a = new ArrayList<>();
        a.add(new Answer(Q1, "u2", "Rajesh Malhotra", "{\"choice\":[\"o2\"]}", true, T0.plusSeconds(7)));
        a.add(new Answer(Q1, "u1", "Fatima Pillai", "{\"choice\":[\"o1\"]}", false, T0));
        a.add(new Answer(Q1, "u3", "Zoya Ahmed", "{\"choice\":[\"o2\"]}", null, T0.plusSeconds(9)));
        a.add(new Answer(Q2, "u1", "Fatima Pillai", "{\"choice\":[\"a\",\"b\"]}", true, T0.plusSeconds(60)));
        a.add(new Answer(Q2, "u2", "Rajesh Malhotra", "{\"choice\":[\"b\",\"c\"]}", false, T0.plusSeconds(61)));
        a.add(new Answer(Q3, "u1", "Fatima Pillai", "{\"choice\":[\"r1\"]}", null, T0.plusSeconds(120)));
        a.add(new Answer(Q4, "u1", "Fatima Pillai", "{\"words\":[\"Seva\",\"Dhairya\",\"seva\"]}", null,
                T0.plusSeconds(180)));
        a.add(new Answer(Q4, "u2", "Rajesh Malhotra", "{\"words\":[\" seva \",\"धैर्य\"]}", null, T0.plusSeconds(181)));
        a.add(new Answer(Q5, "u2", "Rajesh Malhotra", "{\"text\":\"Listen, then \\\"decide\\\"\"}", null,
                T0.plusSeconds(240)));
        a.add(new Answer(Q5, "u3", "=Zoya", "{\"text\":\"=HYPERLINK(\\\"x\\\")\"}", null, T0.plusSeconds(241)));
        return a;
    }

    static List<String> lines(byte[] csv) {
        assertArrayEquals(new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF}, Arrays.copyOf(csv, 3), "UTF-8 BOM");
        return List.of(new String(csv, 3, csv.length - 3, StandardCharsets.UTF_8).split("\n"));
    }

    @Test
    void theCsvFilesShowTheEditorsHtmlAsPlainTextAndTheJsonKeepsIt() {
        // KB-16810: question and option text as the content portal's editor saves them
        Question html = new Question(1, Q1, QuestionType.SINGLE, "POLL",
                "<p>According to you, which areas require <strong>greater</strong> improvement?</p>", null,
                List.of(option("o1", "<p>Better utilization of digital technology &amp; online services.</p>"),
                        option("o2", "<p>Training</p>")), Set.of());
        List<Answer> a = List.of(new Answer(Q1, "u1", "Asha", "{\"choice\":[\"o1\"]}", null, T0));
        Run run = new Run("Program", "do_100", "b1");
        String respondents = lines(BUILDER.respondentsCsv(run, List.of(html), a)).get(1);
        assertTrue(respondents.contains(",\"According to you, which areas require greater improvement?\","),
                respondents);
        assertTrue(respondents.contains(",Better utilization of digital technology & online services.,"), respondents);
        assertFalse(respondents.contains("<"), respondents);
        List<String> results = lines(BUILDER.questionResultsCsv(run, List.of(html), a));
        assertTrue(results.get(1).contains(",Better utilization of digital technology & online services.,1,100,"),
                results.get(1));
        assertTrue(results.get(2).contains(",Training,0,0,"), results.get(2));
        assertEquals(html.text(), BUILDER.summary(List.of(html), a, Instant::toString).get(0).get("text"),
                "the Reports tab JSON keeps the HTML for the portal to show");
    }

    @Test
    void respondentsHaveTheSampleColumnsOneRowPerLearnerPerQuestionInQuestionThenTimeOrder() {
        List<String> l = lines(BUILDER.respondentsCsv(RUN, QUESTIONS, answers()));
        assertEquals("Program Name,Program ID,Batch ID,User ID,Participant,Q no,Question,Type,Mode,Response,"
                + "Is correct,Timestamp", l.get(0));
        assertEquals(11, l.size());
        assertEquals("Karmayogi Kartavya Karyakram,do_100,KKK-RUR-022,u1,Fatima Pillai,1,"
                + "\"Which is an Outer Fruit, for Seema?\",Single choice,Graded,Inner peace of mind,No,"
                + "2026-11-12T11:00:07", l.get(1));
        assertEquals("Karmayogi Kartavya Karyakram,do_100,KKK-RUR-022,u2,Rajesh Malhotra,1,"
                + "\"Which is an Outer Fruit, for Seema?\",Single choice,Graded,Wealth & resources,Yes,"
                + "2026-11-12T11:00:14", l.get(2));
        assertEquals(true, l.get(3).startsWith("Karmayogi Kartavya Karyakram,do_100,KKK-RUR-022,u3,Zoya Ahmed,1,")
                && l.get(3).endsWith(",Wealth & resources,Yes,2026-11-12T11:00:16"),
                "is_correct not saved: worked out from the correct options");
    }

    @Test
    void severalOptionsOrWordsShareOneCellJoinedWithAPipe() {
        List<String> l = lines(BUILDER.respondentsCsv(RUN, QUESTIONS, answers()));
        assertEquals("Karmayogi Kartavya Karyakram,do_100,KKK-RUR-022,u1,Fatima Pillai,2,Select all the Inner Fruits.,"
                + "Multiple choice,Graded,Peace of mind | Quiet satisfaction,Yes,2026-11-12T11:01:07", l.get(4));
        assertEquals("Karmayogi Kartavya Karyakram,do_100,KKK-RUR-022,u1,Fatima Pillai,3,How ready do you feel?,"
                + "Single choice,Poll,Very ready,,2026-11-12T11:02:07", l.get(6), "polls: Is correct blank");
        assertEquals("Karmayogi Kartavya Karyakram,do_100,KKK-RUR-022,u1,Fatima Pillai,4,3 words?,Word cloud,Poll,"
                + "Seva | Dhairya | seva,,2026-11-12T11:03:07", l.get(7));
    }

    @Test
    void openEndedAnswersAreInTheRespondentsFileQuotedAndNeverRunAsFormulas() {
        List<String> l = lines(BUILDER.respondentsCsv(RUN, QUESTIONS, answers()));
        assertEquals("Karmayogi Kartavya Karyakram,do_100,KKK-RUR-022,u2,Rajesh Malhotra,5,In one line?,Open-ended,"
                + "Poll,\"Listen, then \"\"decide\"\"\",,2026-11-12T11:04:07", l.get(9));
        assertEquals("Karmayogi Kartavya Karyakram,do_100,KKK-RUR-022,u3,'=Zoya,5,In one line?,Open-ended,Poll,"
                + "\"'=HYPERLINK(\"\"x\"\")\",,2026-11-12T11:04:08", l.get(10));
    }

    @Test
    void questionResultsHaveTheSampleColumnsWithSharesOfTheLearnersWhoAnswered() {
        List<String> l = lines(BUILDER.questionResultsCsv(RUN, QUESTIONS, answers()));
        assertEquals("Batch ID,Q no,Question,Type,Mode,Answer / option,Responses,Share %,Is correct", l.get(0));
        // Q1: 3 answered; most chosen first
        assertEquals("KKK-RUR-022,1,\"Which is an Outer Fruit, for Seema?\",Single choice,Graded,Wealth & resources,"
                + "2,67,Yes", l.get(1));
        assertEquals("KKK-RUR-022,1,\"Which is an Outer Fruit, for Seema?\",Single choice,Graded,Inner peace of mind,"
                + "1,33,No", l.get(2));
        // Q2: 2 answered, shares add up to more than 100; every option listed
        assertEquals("KKK-RUR-022,2,Select all the Inner Fruits.,Multiple choice,Graded,Quiet satisfaction,2,100,Yes",
                l.get(3));
        assertEquals("KKK-RUR-022,2,Select all the Inner Fruits.,Multiple choice,Graded,Peace of mind,1,50,Yes",
                l.get(4));
        assertEquals("KKK-RUR-022,2,Select all the Inner Fruits.,Multiple choice,Graded,Material gain,1,50,No",
                l.get(5));
        // Q3 poll: Is correct blank; an option nobody chose is still there
        assertEquals("KKK-RUR-022,3,How ready do you feel?,Single choice,Poll,Very ready,1,100,", l.get(6));
        assertEquals("KKK-RUR-022,3,How ready do you feel?,Single choice,Poll,Not yet,0,0,", l.get(7));
    }

    @Test
    void wordCloudListsEveryWordOncePerLearnerWithItsShareOfAllWords() {
        List<String> l = lines(BUILDER.questionResultsCsv(RUN, QUESTIONS, answers()));
        // seva: u1 (twice, counted once) + u2 = 2; dhairya 1; धैर्य 1 → 4 words
        assertEquals("KKK-RUR-022,4,3 words?,Word cloud,Poll,Seva,2,50,", l.get(8));
        assertEquals("KKK-RUR-022,4,3 words?,Word cloud,Poll,Dhairya,1,25,", l.get(9));
        assertEquals("KKK-RUR-022,4,3 words?,Word cloud,Poll,धैर्य,1,25,", l.get(10));
        assertEquals("KKK-RUR-022,5,In one line?,Open-ended,Poll,(free text - see respondents file),2,100,", l.get(11));
        assertEquals(12, l.size());
    }

    @Test
    void aQuestionNobodyAnsweredIsStillListed() {
        List<String> l = lines(BUILDER.questionResultsCsv(RUN, QUESTIONS, List.of()));
        assertEquals("KKK-RUR-022,1,\"Which is an Outer Fruit, for Seema?\",Single choice,Graded,Inner peace of mind,"
                + "0,0,No", l.get(1));
        assertEquals("KKK-RUR-022,4,3 words?,Word cloud,Poll,(no responses),0,0,", l.get(8));
        assertEquals("KKK-RUR-022,5,In one line?,Open-ended,Poll,(free text - see respondents file),0,0,", l.get(9));
        assertEquals(1, lines(BUILDER.respondentsCsv(RUN, QUESTIONS, List.of())).size(), "header only");
    }

    @Test
    void fileNamePartsAreSafe() {
        assertEquals("KKK_RUR-022_x.y", ReportBuilder.fileNamePart("KKK/RUR-022:x.y"));
    }

    // ── Reports tab (JSON) ──────────

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> list(Object o) {
        return (List<Map<String, Object>>) o;
    }

    @Test
    void summaryCardsHaveTheCountsOfTheFigmaReportsTab() {
        List<Map<String, Object>> cards = BUILDER.summary(QUESTIONS, answers(), Instant::toString);
        assertEquals(5, cards.size());
        Map<String, Object> q1 = cards.get(0);
        assertEquals(1, q1.get("questionNo"));
        assertEquals(Q1.toString(), q1.get("questionId"));
        assertEquals("SINGLE", q1.get("type"));
        assertEquals("GRADED", q1.get("mode"));
        assertEquals(3, q1.get("responseCount"));
        assertEquals(2, q1.get("correctCount"), "u3's is_correct not saved: worked out");
        assertEquals(67, q1.get("correctPercent"));
        // deck order, every option
        assertEquals(List.of("o1", "o2"), list(q1.get("options")).stream().map(o -> o.get("id")).toList());
        Map<String, Object> o2 = list(q1.get("options")).get(1);
        assertEquals("Wealth & resources", o2.get("text"));
        assertEquals(true, o2.get("correct"));
        assertEquals(2, o2.get("count"));
        assertEquals(67, o2.get("percent"));

        Map<String, Object> q2 = cards.get(1);
        assertEquals(50, q2.get("correctPercent"), "multiple choice: exactly the correct options");
        assertEquals(1, q2.get("incorrectCount"));
        assertEquals(List.of("A", "B", "C"), list(q2.get("options")).stream().map(o -> o.get("label")).toList());
        assertEquals(List.of(1, 2, 1), list(q2.get("options")).stream().map(o -> o.get("count")).toList());

        Map<String, Object> q3 = cards.get(2);
        assertNull(q3.get("correctPercent"), "poll");
        assertNull(list(q3.get("options")).get(0).get("correct"));
    }

    @Test
    void summaryHasEveryWordAndTheOpenEndedAnswersWithNames() {
        List<Map<String, Object>> cards = BUILDER.summary(QUESTIONS, answers(), Instant::toString);
        List<Map<String, Object>> words = list(cards.get(3).get("words"));
        assertEquals(List.of("Seva", "Dhairya", "धैर्य"), words.stream().map(w -> w.get("word")).toList());
        assertEquals(List.of(2, 1, 1), words.stream().map(w -> w.get("count")).toList());
        assertEquals(50, words.get(0).get("percent"));
        List<Map<String, Object>> texts = list(cards.get(4).get("textAnswers"));
        assertEquals(2, texts.size());
        assertEquals("u2", texts.get(0).get("userId"));
        assertEquals("Rajesh Malhotra", texts.get(0).get("name"));
        assertEquals("Listen, then \"decide\"", texts.get(0).get("text"));
        assertEquals(T0.plusSeconds(240).toString(), texts.get(0).get("answeredOn"));
        assertEquals(1, BUILDER.summary(QUESTIONS, List.of(), Instant::toString).get(0).get("questionNo"));
        assertEquals(3, ReportBuilder.responders(answers()));
    }

    @Test
    void whoRespondedOfAGradedMultipleChoiceIsCorrectAndIncorrect() {
        Question q2 = QUESTIONS.get(1);
        Map<String, Object> all = BUILDER.respondents(q2, answers(), null, null, Instant::toString);
        assertEquals(2, all.get("count"));
        assertNull(all.get("respondents"), "graded multiple choice: responderGroups instead of one list");
        assertEquals(List.of("a", "b"), all.get("correctOptionIds"));
        assertEquals(List.of("A", "B"), all.get("correctLabels"));
        List<Map<String, Object>> groups = list(all.get("responderGroups"));
        assertEquals(List.of("CORRECT", "INCORRECT"), groups.stream().map(g -> g.get("outcome")).toList());
        assertEquals(List.of(1, 1), groups.stream().map(g -> g.get("count")).toList());
        Map<String, Object> first = list(groups.get(0).get("respondents")).get(0);
        assertEquals("Fatima Pillai", first.get("name"));
        assertEquals(true, first.get("isCorrect"));
        assertEquals(T0.plusSeconds(60).toString(), first.get("answeredOn"));
        assertEquals(List.of(Map.of("id", "a", "text", "Peace of mind"), Map.of("id", "b", "text", "Quiet satisfaction")),
                first.get("choice"));
        assertEquals(List.of("A", "B"), first.get("choiceLabels"));
        Map<String, Object> wrong = list(groups.get(1).get("respondents")).get(0);
        assertEquals("u2 [B, C] false", wrong.get("userId") + " " + wrong.get("choiceLabels") + " "
                + wrong.get("isCorrect"));

        Map<String, Object> optionC = BUILDER.respondents(q2, answers(), "c", null, Instant::toString);
        assertEquals("c", optionC.get("optionId"));
        assertEquals(1, optionC.get("count"), "only the learners who chose it");
        assertEquals(2, optionC.get("responseCount"));
        assertEquals(List.of(0, 1), list(optionC.get("responderGroups")).stream().map(g -> g.get("count")).toList());
    }

    @Test
    void whoRespondedOfOtherQuestionsListsTheLearnersOfAnOptionOrAWordOrTheWholeQuestion() {
        Map<String, Object> single = BUILDER.respondents(QUESTIONS.get(0), answers(), null, null, Instant::toString);
        assertNull(single.get("responderGroups"), "graded single choice: one list");
        assertNull(single.get("correctLabels"));
        assertEquals(3, single.get("count"));
        Map<String, Object> fatima = list(single.get("respondents")).get(0);
        assertEquals("u1 false", fatima.get("userId") + " " + fatima.get("isCorrect"), "oldest first");
        assertEquals(List.of(Map.of("id", "o1", "text", "Inner peace of mind")), fatima.get("choice"));
        assertFalse(fatima.containsKey("choiceLabels"));

        Map<String, Object> optionO2 = BUILDER.respondents(QUESTIONS.get(0), answers(), "o2", null, Instant::toString);
        assertEquals("o2", optionO2.get("optionId"));
        assertEquals(List.of("u2", "u3"), list(optionO2.get("respondents")).stream().map(r -> r.get("userId")).toList());

        Map<String, Object> poll = BUILDER.respondents(QUESTIONS.get(2), answers(), null, null, Instant::toString);
        assertFalse(list(poll.get("respondents")).get(0).containsKey("isCorrect"), "polls: no isCorrect");

        Map<String, Object> seva = BUILDER.respondents(QUESTIONS.get(3), answers(), null, " SEVA ", Instant::toString);
        assertEquals(List.of("u1", "u2"), list(seva.get("respondents")).stream().map(r -> r.get("userId")).toList());
        assertNull(list(seva.get("respondents")).get(0).get("isCorrect"), "polls: no isCorrect");

        Map<String, Object> text = BUILDER.respondents(QUESTIONS.get(4), answers(), null, null, Instant::toString);
        assertEquals("=HYPERLINK(\"x\")", list(text.get("respondents")).get(1).get("text"), "JSON is not escaped");
    }

    @Test
    void wordsDifferingOnlyInCaseOrSpacesAreOneWord() {
        assertEquals("New Delhi", ReportBuilder.normalisedWord("  New \t  Delhi "));
        assertEquals(ReportBuilder.wordKey("new delhi"), ReportBuilder.wordKey("New  Delhi"));
        List<Answer> a = List.of(
                new Answer(Q4, "u1", "A", "{\"words\":[\"New  Delhi\"]}", null, T0),
                new Answer(Q4, "u2", "B", "{\"words\":[\"new delhi\", \"NEW\\u00A0DELHI\"]}", null, T0.plusSeconds(1)));
        List<Map<String, Object>> words = list(BUILDER.summary(QUESTIONS, a, Instant::toString).get(3).get("words"));
        assertEquals(1, words.size(), words.toString());
        assertEquals("New Delhi", words.get(0).get("word"), "shown as first written, inner spaces made one");
        assertEquals(2, words.get(0).get("count"), "once per learner");
        Map<String, Object> who = BUILDER.respondents(QUESTIONS.get(3), a, null, "NEW   delhi", Instant::toString);
        assertEquals("NEW delhi", who.get("word"), "the word asked for, tidied");
        assertEquals(2, who.get("count"));
    }

    @Test
    void theTabAndWhoRespondedCountLearnersNotRows() {
        // two rows for one learner (not possible in rts_response, whose key has user_id): still one response
        List<Answer> a = List.of(
                new Answer(Q1, "u1", "Fatima Pillai", "{\"choice\":[\"o1\"]}", false, T0),
                new Answer(Q1, "u1", "Fatima Pillai", "{\"choice\":[\"o2\"]}", true, T0.plusSeconds(5)),
                new Answer(Q1, "u2", "Rajesh Malhotra", "{\"choice\":[\"o2\"]}", true, T0.plusSeconds(9)));
        assertEquals(2, BUILDER.summary(QUESTIONS, a, Instant::toString).get(0).get("responseCount"));
        assertEquals(2, BUILDER.respondents(QUESTIONS.get(0), a, null, null, Instant::toString).get("responseCount"));
    }
}
