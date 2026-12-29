package com.igot.cb.rtsapi.validation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.model.CreateGroupBody.Option;
import com.igot.cb.rtsapi.model.CreateGroupBody.Question;
import com.igot.cb.rtsapi.model.CreateGroupBody.Request;
import com.igot.cb.rtsapi.model.NewGroup;
import com.igot.cb.rtsapi.model.QuestionType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class QuestionGroupValidatorTest {

    private final QuestionGroupValidator validator = new QuestionGroupValidator(TestSettings.settings());

    /** A question without image (questionImageUrl null). */
    static Question q(String type, String mode, String text, List<Option> options, List<String> correct,
            Integer maxChars) {
        return new Question(type, mode, text, null, options, correct, maxChars);
    }

    /** An option without image. */
    static Option opt(String id, String text) {
        return new Option(id, text, null);
    }

    static List<Option> options(int n) {
        List<Option> list = new ArrayList<>();
        for (int i = 1; i <= n; i++) {
            list.add(opt("o" + i, "Option " + i));
        }
        return list;
    }

    static Question single() {
        return q("SINGLE", "GRADED", "Which one?", options(2), List.of("o2"), null);
    }

    static Request request(List<Question> questions) {
        return new Request("do_1147", "do_1148", null, "Design Understanding", "Check-in", questions);
    }

    private static String error(Request r, QuestionGroupValidator v) {
        RtsApiException e = assertThrows(RtsApiException.class, () -> v.validateCreate(r));
        assertEquals(ErrorCodes.INVALID_REQUEST, e.code());
        return e.getMessage();
    }

    private String error(Request r) {
        return error(r, validator);
    }

    @Test
    void validGroupIsTrimmedAndDefaulted() {
        Request r = new Request("do_1147", "do_1148", null, "  Title  ", "  ", List.of(
                q("MULTI", "POLL", " Pick ", options(3), null, null),
                q("TEXT", null, "Why?", null, null, null),
                q("WORD_CLOUD", null, "One word", List.of(), List.of(), 5)));
        NewGroup g = validator.validateCreate(r);
        assertEquals("Title", g.title());
        assertNull(g.description(), "blank description is dropped");
        assertEquals("Pick", g.questions().get(0).text());
        assertEquals(List.of(), g.questions().get(0).correctOptionIds(), "POLL has no correct options");
        assertEquals(300, g.questions().get(1).maxChars(), "TEXT default = backend max");
        assertEquals(5, g.questions().get(2).maxChars());
        assertEquals(QuestionType.WORD_CLOUD, g.questions().get(2).type());
    }

    @Test
    void requestIsRequired() {
        assertTrue(error(null).contains("request"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "do_", "1147", "do_11/../x", "do_1 2", "do_abc$", "DO_1147"})
    void programIdMustBeAContentId(String id) {
        assertTrue(error(new Request(id, "do_1148", null, "T", null, List.of(single()))).contains("programId"));
    }

    @Test
    void sessionIdIsRequired() {
        assertTrue(error(new Request("do_1", null, null, "T", null, List.of(single()))).contains("sessionId"));
    }

    @Test
    void titleLimits() {
        assertTrue(error(new Request("do_1", "do_2", null, "   ", null, List.of(single()))).contains("title"));
        assertTrue(error(new Request("do_1", "do_2", null, "x".repeat(201), null, List.of(single())))
                .contains("title: at most 200"));
        validator.validateCreate(new Request("do_1", "do_2", null, "x".repeat(200), null, List.of(single())));
    }

    @Test
    void descriptionLimit() {
        assertTrue(error(new Request("do_1", "do_2", null, "T", "d".repeat(1001), List.of(single())))
                .contains("description"));
        validator.validateCreate(new Request("do_1", "do_2", null, "T", "d".repeat(1000), List.of(single())));
    }

    @Test
    void controlCharactersAreRejected() {
        assertTrue(error(new Request("do_1", "do_2", null, "Ti\u0000tle", null, List.of(single()))).contains("control"));
    }

    @Test
    void questionCount() {
        assertTrue(error(request(List.of())).contains("questions: 1-10"));
        assertTrue(error(request(null)).contains("questions"));
        List<Question> eleven = new ArrayList<>();
        for (int i = 0; i < 11; i++) {
            eleven.add(single());
        }
        assertTrue(error(request(eleven)).contains("questions: 1-10"));
        validator.validateCreate(request(eleven.subList(0, 10)));
    }

    @Test
    void nullQuestion() {
        assertTrue(error(request(Arrays.asList(single(), null))).contains("questions[1]: is required"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "single", "RATING", "TEXTX"})
    void typeMustBeKnown(String type) {
        assertTrue(error(request(List.of(q(type, "POLL", "Q", options(2), null, null))))
                .contains("questions[0].type"));
    }

    @Test
    void questionTextLimit() {
        assertTrue(error(request(List.of(q("TEXT", null, "q".repeat(1001), null, null, null))))
                .contains("questions[0].text"));
    }

    @Test
    void choiceNeedsMode() {
        assertTrue(error(request(List.of(q("SINGLE", null, "Q", options(2), null, null))))
                .contains("mode"));
        assertTrue(error(request(List.of(q("SINGLE", "graded", "Q", options(2), List.of("o1"), null))))
                .contains("mode"));
    }

    @Test
    void optionCount() {
        assertTrue(error(request(List.of(q("MULTI", "POLL", "Q", options(1), null, null))))
                .contains("options: 2-20"));
        assertTrue(error(request(List.of(q("MULTI", "POLL", "Q", options(21), null, null))))
                .contains("options: 2-20"));
        validator.validateCreate(request(List.of(q("MULTI", "POLL", "Q", options(20), null, null))));
    }

    @Test
    void optionIdsAndTexts() {
        List<Option> dupId = List.of(opt("a", "A"), opt("a", "B"));
        assertTrue(error(request(List.of(q("MULTI", "POLL", "Q", dupId, null, null)))).contains("duplicate option id"));
        List<Option> dupText = List.of(opt("a", "Same"), opt("b", "same"));
        assertTrue(error(request(List.of(q("MULTI", "POLL", "Q", dupText, null, null)))).contains("duplicate option text"));
        List<Option> badId = List.of(opt("a b", "A"), opt("<x>", "B"));
        assertTrue(error(request(List.of(q("MULTI", "POLL", "Q", badId, null, null)))).contains(".id"));
        List<Option> longText = List.of(opt("a", "x".repeat(501)), opt("b", "B"));
        assertTrue(error(request(List.of(q("MULTI", "POLL", "Q", longText, null, null)))).contains("at most 500"));
        assertTrue(error(request(List.of(q("MULTI", "POLL", "Q", Arrays.asList(opt("a", "A"), null), null, null))))
                .contains("options[1]: is required"));
    }

    @Test
    void gradedCorrectAnswers() {
        assertTrue(error(request(List.of(q("SINGLE", "GRADED", "Q", options(3), List.of(), null)))).contains("correctOptionIds"));
        assertTrue(error(request(List.of(q("SINGLE", "GRADED", "Q", options(3), List.of("o1", "o2"), null)))).contains("exactly one"));
        assertTrue(error(request(List.of(q("MULTI", "GRADED", "Q", options(3), List.of("o9"), null)))).contains("correctOptionIds"));
        assertTrue(error(request(List.of(q("MULTI", "GRADED", "Q", options(3), List.of("o1", "o1"), null)))).contains("without repeats"));
        NewGroup g = validator.validateCreate(request(List.of(q("MULTI", "GRADED", "Q", options(3), List.of("o1", "o3"), null))));
        assertEquals(List.of("o1", "o3"), g.questions().get(0).correctOptionIds());
    }

    @Test
    void pollHasNoCorrectAnswers() {
        assertTrue(error(request(List.of(q("SINGLE", "POLL", "Q", options(2), List.of("o1"), null)))).contains("POLL"));
    }

    @Test
    void choiceHasNoMaxChars() {
        assertTrue(error(request(List.of(q("SINGLE", "GRADED", "Q", options(2), List.of("o1"), 10)))).contains("maxChars"));
    }

    @Test
    void freeTextRules() {
        assertTrue(error(request(List.of(q("TEXT", "POLL", "Q", null, null, null)))).contains("mode"));
        assertTrue(error(request(List.of(q("TEXT", null, "Q", options(2), null, null)))).contains("options"));
        assertTrue(error(request(List.of(q("TEXT", null, "Q", null, List.of("o1"), null)))).contains("correctOptionIds"));
        assertTrue(error(request(List.of(q("TEXT", null, "Q", null, null, 0)))).contains("maxChars: must be 1-300"));
        assertTrue(error(request(List.of(q("TEXT", null, "Q", null, null, 301)))).contains("maxChars: must be 1-300"));
        assertTrue(error(request(List.of(q("WORD_CLOUD", null, "Q", null, null, 21)))).contains("1-20"));
        assertTrue(error(request(List.of(q("WORD_CLOUD", null, "Q", null, null, -5)))).contains("1-20"));
        validator.validateCreate(request(List.of(q("TEXT", null, "Q", null, null, 300))));
        validator.validateCreate(request(List.of(q("WORD_CLOUD", null, "Q", null, null, 20))));
    }

    @Test
    void htmlAndQuotesAreKeptAsText() {
        NewGroup g = validator.validateCreate(new Request("do_1", "do_2", null, "<script>alert(1)</script>",
                "x'); DROP TABLE rts_question; --", List.of(single())));
        assertEquals("<script>alert(1)</script>", g.title(), "stored as plain text, never as HTML");
        assertEquals("x'); DROP TABLE rts_question; --", g.description());
    }

    @Test
    void allErrorsAreReportedTogether() {
        String msg = error(new Request("bad", null, null, "", null, List.of(
                q("SINGLE", null, "", options(1), null, null))));
        assertTrue(msg.contains("programId") && msg.contains("sessionId") && msg.contains("title")
                && msg.contains("questions[0].text") && msg.contains("questions[0].mode"), msg);
    }

    // ── images (question and option) ──────────

    static Question withImages(String questionImage, String optionImage) {
        return new Question("SINGLE", "GRADED", "Which one?", questionImage,
                List.of(new Option("o1", "A", optionImage), new Option("o2", "B", null)), List.of("o1"), null);
    }

    @Test
    void httpsImageUrlsAreKept() {
        NewGroup g = validator.validateCreate(request(List.of(
                withImages("https://bucket.example/rts/q1.png", "https://bucket.example/rts/o1.png"),
                new Question("TEXT", null, "Why?", "https://bucket.example/rts/q2.png", null, null, null))));
        assertEquals("https://bucket.example/rts/q1.png", g.questions().get(0).imageUrl());
        assertEquals("https://bucket.example/rts/o1.png", g.questions().get(0).options().get(0).imageUrl());
        assertNull(g.questions().get(0).options().get(1).imageUrl());
        assertEquals("https://bucket.example/rts/q2.png", g.questions().get(1).imageUrl());
    }

    @Test
    void emptyImageUrlMeansNoImage() {
        NewGroup g = validator.validateCreate(request(List.of(withImages("", ""))));
        assertNull(g.questions().get(0).imageUrl());
        assertNull(g.questions().get(0).options().get(0).imageUrl());
    }

    @ParameterizedTest
    @ValueSource(strings = { "http://bucket.example/q.png", "javascript:alert(1)", "data:image/png;base64,AAAA",
            "file:///etc/passwd", "//bucket.example/q.png", "https://user:pw@bucket.example/q.png",
            "https://bucket.example/a/../../secret", "https://bucket.example/q 1.png", "https:///q.png",
            "https://bucket.example/q.png\n", "not a url" })
    void unsafeImageUrlsAre400(String url) {
        String msg = error(request(List.of(withImages(url, null))));
        assertTrue(msg.contains("questions[0].questionImageUrl"), msg);
        String optMsg = error(request(List.of(withImages(null, url))));
        assertTrue(optMsg.contains("questions[0].options[0].imageUrl"), optMsg);
    }

    @Test
    void tooLongImageUrlIs400() {
        String msg = error(request(List.of(withImages("https://bucket.example/" + "a".repeat(2100), null))));
        assertTrue(msg.contains("at most 2048"), msg);
    }

    @ParameterizedTest
    @ValueSource(strings = { "https://portal.dev.karmayogibharat.net/content-store/q1.png",
            "https://karmayogibharat.net/q1.png", "https://portal.igotkarmayogi.gov.in/assets/q1.png",
            "https://storage.googleapis.com/igot/rts/q1.png", "https://PORTAL.UAT.KarmayogiBharat.NET/q1.png" })
    void portalAndStorageDomainsAndTheirSubdomainsAreAllowed(String url) {
        validator.validateCreate(request(List.of(withImages(url, url))));
    }

    @ParameterizedTest
    @ValueSource(strings = { "https://evil.example/q1.png", "https://notkarmayogibharat.net/q1.png",
            "https://karmayogibharat.net.evil.com/q1.png", "https://storage.googleapis.com.attacker.net/q1.png",
            "https://googleapis.com/q1.png" })
    void otherAndLookAlikeDomainsAre400(String url) {
        String msg = error(request(List.of(withImages(url, null))));
        assertTrue(msg.contains("questions[0].questionImageUrl"), msg);
    }

    @Test
    void noConfiguredDomainsRefusesEveryImage() {
        QuestionGroupValidator v = new QuestionGroupValidator(TestSettings.settings(60, List.of()));
        String msg = error(request(List.of(withImages("https://storage.googleapis.com/igot/q1.png", null))), v);
        assertTrue(msg.contains("questionImageUrl"), msg);
        // no image at all is still fine
        v.validateCreate(request(List.of(single())));
    }

    @Test
    void configuredDomainsAreTrimmedAndLowerCased() {
        QuestionGroupValidator v = new QuestionGroupValidator(
                TestSettings.settings(60, List.of("  .Example.ORG ", "")));
        v.validateCreate(request(List.of(withImages("https://cdn.example.org/q1.png", null))));
        error(request(List.of(withImages("https://storage.googleapis.com/q1.png", null))), v);
    }

    // ── batchId ──────────

    @Test
    void batchIdIsOptionalAndChecked() {
        assertNull(validator.validateCreate(request(List.of(single()))).batchId());
        assertNull(validator.validateCreate(new Request("do_1147", "do_1148", "", "T", null, List.of(single())))
                .batchId());
        assertEquals("0141775_b-1", validator.validateCreate(
                new Request("do_1147", "do_1148", "0141775_b-1", "T", null, List.of(single()))).batchId());
        assertTrue(error(new Request("do_1147", "do_1148", "b/../x", "T", null, List.of(single())))
                .contains("batchId"));
        assertTrue(error(new Request("do_1147", "do_1148", "x".repeat(65), "T", null, List.of(single())))
                .contains("batchId"));
    }

    // ── group key (#2 Read / #3 / #4) ──────────

    @Test
    void groupKeyNeedsThreeContentIds() {
        validator.validateGroupKey("do_1", "do_2", "do_3");
        RtsApiException e = assertThrows(RtsApiException.class, () -> validator.validateGroupKey("do_1", null, "x"));
        assertTrue(e.getMessage().contains("sessionId") && e.getMessage().contains("rtsQuestionGroupId"), e.getMessage());
        assertThrows(RtsApiException.class, () -> validator.validateGroupKey("../etc", "do_2", "do_3"));
        assertThrows(RtsApiException.class, () -> validator.validateGroupKey("do_1", "do_2' OR 1=1", "do_3"));
    }

    // ── #3 Update ──────────

    static com.igot.cb.rtsapi.model.UpdateGroupBody.Request update(String sessionId, String updatedOn,
            List<Question> questions) {
        return new com.igot.cb.rtsapi.model.UpdateGroupBody.Request(sessionId, updatedOn, "  New title  ", null,
                questions);
    }

    private String updateError(String programId, String groupId, com.igot.cb.rtsapi.model.UpdateGroupBody.Request r) {
        RtsApiException e = assertThrows(RtsApiException.class, () -> validator.validateUpdate(programId, groupId, r));
        assertEquals(ErrorCodes.INVALID_REQUEST, e.code());
        return e.getMessage();
    }

    @Test
    void validUpdateIsTrimmedWithDefaults() {
        com.igot.cb.rtsapi.model.GroupUpdate u = validator.validateUpdate("do_100", "do_g1", update("do_300",
                "2026-12-02T10:00:00.123Z", List.of(single(), q("TEXT", null, "Free", null, null, null))));
        assertEquals("do_100", u.programId());
        assertEquals("do_g1", u.groupId());
        assertEquals("do_300", u.sessionId());
        assertEquals(java.time.Instant.parse("2026-12-02T10:00:00.123Z"), u.expectedUpdatedOn());
        assertEquals("New title", u.title());
        assertNull(u.description());
        assertEquals(2, u.questions().size());
        assertEquals(300, u.questions().get(1).maxChars());
    }

    @Test
    void updateNeedsTheRequestIdsAndAValidVersion() {
        assertThrows(RtsApiException.class, () -> validator.validateUpdate("do_100", "do_g1", null));
        assertTrue(updateError("do_100", "do_g1", update("do_300", null, List.of(single())))
                .contains("updatedOn: is required"));
        assertTrue(updateError("do_100", "do_g1", update("do_300", "2026-12-02", List.of(single())))
                .contains("updatedOn: must be the updatedOn"));
        assertTrue(updateError("do_100", "do_g1", update(null, "2026-12-02T10:00:00.000Z", List.of(single())))
                .contains("sessionId"));
        String e = updateError("prog", "g1", update("do_300", "2026-12-02T10:00:00.000Z", List.of(single())));
        assertTrue(e.contains("programId") && e.contains("rtsQuestionGroupId"), e);
    }

    @Test
    void updatedOnIsReadInTheConfiguredTimestampFormat() {
        QuestionGroupValidator custom = new QuestionGroupValidator(
                com.igot.cb.rtsapi.TestSettings.withTimestampFormat("dd-MM-yyyy HH:mm:ss.SSS"));
        assertEquals(java.time.Instant.parse("2026-12-02T10:00:00.123Z"), custom.validateUpdate("do_100", "do_g1",
                update("do_300", "02-12-2026 10:00:00.123", List.of(single()))).expectedUpdatedOn());
        RtsApiException e = assertThrows(RtsApiException.class, () -> custom.validateUpdate("do_100", "do_g1",
                update("do_300", "2026-12-02T10:00:00.123Z", List.of(single()))));
        assertTrue(e.getMessage().contains("updatedOn: must be the updatedOn"), e.getMessage());
    }

    @Test
    void updateAppliesTheCreateQuestionRules() {
        assertTrue(updateError("do_100", "do_g1", update("do_300", "2026-12-02T10:00:00.000Z", List.of()))
                .contains("questions: 1-10 questions are required"));
        List<Question> eleven = new ArrayList<>();
        for (int i = 0; i < 11; i++) {
            eleven.add(single());
        }
        assertTrue(updateError("do_100", "do_g1", update("do_300", "2026-12-02T10:00:00.000Z", eleven))
                .contains("questions: 1-10"));
        assertTrue(updateError("do_100", "do_g1", update("do_300", "2026-12-02T10:00:00.000Z",
                List.of(q("SINGLE", "POLL", "Q", options(2), List.of("o1"), null))))
                .startsWith("questions[0]"));
    }

    // ── #6 Search ──────────

    static com.igot.cb.rtsapi.model.SearchGroupBody.Request searchReq(String programId, String createdBy, Integer page,
            Integer limit) {
        return new com.igot.cb.rtsapi.model.SearchGroupBody.Request(programId,
                createdBy == null ? null : new com.igot.cb.rtsapi.model.SearchGroupBody.Filters(createdBy, null, null), page, limit);
    }

    String searchError(com.igot.cb.rtsapi.model.SearchGroupBody.Request r) {
        return assertThrows(RtsApiException.class, () -> validator.validateSearch(r)).getMessage();
    }

    @Test
    void searchDefaultsAndCreatedBy() {
        com.igot.cb.rtsapi.model.GroupSearch q = validator.validateSearch(searchReq("do_100", null, null, null));
        assertEquals("do_100", q.programId());
        assertNull(q.createdBy());
        assertEquals(0, q.page());
        assertEquals(20, q.limit());
        com.igot.cb.rtsapi.model.GroupSearch byUser = validator.validateSearch(
                searchReq("do_100", " 25311a4f-fa42-4cf7-882a-5e79198edfcb ", 3, 50));
        assertEquals("25311a4f-fa42-4cf7-882a-5e79198edfcb", byUser.createdBy());
        assertEquals(150, byUser.from());
        assertNull(validator.validateSearch(new com.igot.cb.rtsapi.model.SearchGroupBody.Request("do_100",
                new com.igot.cb.rtsapi.model.SearchGroupBody.Filters(null, null, null), 0, 1)).createdBy(), "empty filters = all");
    }

    @Test
    void searchWithoutProgramIdIsAllPrograms() {
        com.igot.cb.rtsapi.model.GroupSearch q = validator.validateSearch(searchReq(null, null, 1, 10));
        assertNull(q.programId(), "left out = all programs (the service limits it to the caller's own)");
        assertEquals(10, q.from());
        assertTrue(searchError(searchReq(null, "cc1' OR 1", null, null)).contains("filters.createdBy"));
    }

    @Test
    void searchRejectsBadValues() {
        assertThrows(RtsApiException.class, () -> validator.validateSearch(null));
        assertTrue(searchError(searchReq("prog", null, null, null)).contains("programId: must be a content id"));
        assertTrue(searchError(searchReq("", null, null, null)).contains("programId"), "empty is not left out");
        assertTrue(searchError(searchReq("do_100", "  ", null, null)).contains("filters.createdBy: must be a user id"));
        assertTrue(searchError(searchReq("do_100", "cc1\" OR \"1", null, null)).contains("filters.createdBy"));
        assertTrue(searchError(searchReq("do_100", "a".repeat(65), null, null)).contains("filters.createdBy"));
        assertTrue(searchError(searchReq("do_100", null, -1, null)).contains("page"));
        assertTrue(searchError(searchReq("do_100", null, null, 0)).contains("limit: must be 1-50"));
        assertTrue(searchError(searchReq("do_100", null, null, 51)).contains("limit: must be 1-50"));
        assertTrue(searchError(searchReq("do_100", null, 20, 50)).contains("1000"));
        validator.validateSearch(searchReq("do_100", null, 19, 50));
        assertTrue(searchError(searchReq("do_100", null, Integer.MAX_VALUE, 50)).contains("1000"), "no overflow");
    }

    // ── #5 Copy ──────────

    static com.igot.cb.rtsapi.model.CopyGroupBody.Request copyReq(String targetProgram, String targetSession,
            String batchId, String title) {
        return new com.igot.cb.rtsapi.model.CopyGroupBody.Request("do_100", "do_300", "do_900",
                new com.igot.cb.rtsapi.model.CopyGroupBody.Target(targetProgram, targetSession, batchId), title);
    }

    String copyError(com.igot.cb.rtsapi.model.CopyGroupBody.Request r) {
        return assertThrows(RtsApiException.class, () -> validator.validateCopy(r)).getMessage();
    }

    @Test
    void copyTakesSourceTargetAndOptionalTitle() {
        com.igot.cb.rtsapi.model.GroupCopy c = validator.validateCopy(copyReq("do_100", "do_301", null, null));
        assertEquals("do_100", c.programId());
        assertEquals("do_300", c.sessionId());
        assertEquals("do_900", c.groupId());
        assertEquals("do_301", c.targetSessionId());
        assertNull(c.targetBatchId());
        assertNull(c.title(), "no title = named from the source");
        assertEquals("Mine", validator.validateCopy(copyReq("do_100", "do_301", "", "  Mine ")).title());
        assertEquals("b-1", validator.validateCopy(copyReq("do_100", "do_301", "b-1", null)).targetBatchId());
        assertEquals("do_100", c.targetProgramId());
        assertFalse(c.crossProgram());
    }

    @Test
    void copyToAnotherProgramIsAccepted() {
        com.igot.cb.rtsapi.model.GroupCopy c = validator.validateCopy(copyReq("do_500", "do_600", null, null));
        assertEquals("do_100", c.programId(), "the source's program");
        assertEquals("do_500", c.targetProgramId());
        assertEquals("do_600", c.targetSessionId());
        assertTrue(c.crossProgram());
    }

    @Test
    void copyRejectsBadValues() {
        assertThrows(RtsApiException.class, () -> validator.validateCopy(null));
        assertTrue(copyError(new com.igot.cb.rtsapi.model.CopyGroupBody.Request("do_100", "do_300", "do_900", null,
                null)).contains("target: is required"));
        assertTrue(copyError(copyReq(null, "do_301", null, null)).contains("target.programId: must be a content id"));
        assertTrue(copyError(copyReq("do_100", "s1", null, null)).contains("target.sessionId"));
        assertTrue(copyError(copyReq("do_100", "do_301", "b 1", null)).contains("target.batchId"));
        assertTrue(copyError(copyReq("do_100", "do_301", null, "x".repeat(201))).contains("title: at most 200"));
        String both = copyError(new com.igot.cb.rtsapi.model.CopyGroupBody.Request("do_100", null, "g1",
                new com.igot.cb.rtsapi.model.CopyGroupBody.Target("do_100", "do_301", null), null));
        assertTrue(both.contains("sessionId: must be a content id") && both.contains("rtsQuestionGroupId: must be a content id"),
                "all problems reported together: " + both);
    }

    @Test
    void copiedContentMustMeetTheCurrentRules() {
        Request ok = new Request("do_100", "do_301", null, "T (Copy)", null, List.of(
                new Question("TEXT", null, "Q", null, null, null, 100)));
        assertEquals("do_301", validator.validateCopySource(ok).sessionId());
        Request stale = new Request("do_100", "do_301", null, "T (Copy)", null, List.of(
                new Question("TEXT", null, "Q", null, null, null, 500)));
        RtsApiException e = assertThrows(RtsApiException.class, () -> validator.validateCopySource(stale));
        assertEquals(ErrorCodes.INVALID_REQUEST, e.code());
        assertTrue(e.getMessage().startsWith("The interaction being copied no longer meets the current rules: "
                + "questions[0].maxChars"), e.getMessage());
    }
}
