package com.igot.cb.rtsapi.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.common.ApiFile;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.CachedProgramClient;
import com.igot.cb.rtsapi.integration.CoordinatorClient;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.model.QuestionType;
import com.igot.cb.rtsapi.report.ReportBuilder;
import com.igot.cb.rtsapi.report.ReportBuilder.Answer;
import com.igot.cb.rtsapi.report.ReportBuilder.Option;
import com.igot.cb.rtsapi.report.ReportBuilder.Question;
import com.igot.cb.rtsapi.report.ReportBuilder.Run;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredInteraction;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredQuestion;
import com.igot.cb.rtsapi.support.Timestamps;
import com.igot.cb.rtsapi.validation.QuestionGroupValidator;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Reports of one run of an interaction in a batch session, available once the run has ended:
 * <ul>
 * <li>{@link #csv}: one of the two CSV files (respondents, question results; layout of the sample reports).</li>
 * <li>{@link #summary}: the question cards of the Reports tab (JSON).</li>
 * <li>{@link #respondents}: "Who responded" of one question card, optionally of one option or word (JSON).</li>
 * </ul>
 * All three load the run the same way ({@link #load}), so the tab and the files always show the same numbers. Checks,
 * in order: ids (400) → coordinator / trainer of the program (403) → program (404) and the session in it (404) → batch
 * in the program (404) and rights on it, as for LAUNCH (AccessPolicy.batchAccess MANAGER: a Program Coordinator, or a
 * trainer whose batchSettings allow it; 403); also after the batch has ended → the run in this batch session ended
 * (409 RTS_SESSION_NOT_ENDED while it is not launched or still live) → the interaction (404). Then the interaction's
 * questions (locked at launch, so the same as during the run) and one read of the run's rts_response partition (at
 * most learners x questions rows). Counting runs off the event loop.
 */
@Service
public class ReportService {

    private static final Logger log = LoggerFactory.getLogger(ReportService.class);
    private static final List<String> ANSWER_FIELDS = List.of(Constants.QUESTION_ID, Constants.USER_ID,
            Constants.USER_NAME, Constants.ANSWER, Constants.IS_CORRECT, Constants.ANSWERED_ON);

    /** Where the interaction ran: the run's ids. */
    public record RunKey(String programId, String batchId, String sessionId, String groupId) {
    }

    /** Which CSV file to download. */
    public enum ReportType {
        RESPONDENTS("respondents"), QUESTION_RESULTS("question_results");

        private final String fileSuffix;

        ReportType(String fileSuffix) {
            this.fileSuffix = fileSuffix;
        }

        static ReportType parse(String value) {
            if (value != null) {
                for (ReportType t : values()) {
                    if (t.name().equalsIgnoreCase(value.strip())) {
                        return t;
                    }
                }
            }
            throw RtsApiException.invalid(Constants.VAL_REPORT_TYPE);
        }
    }

    /** One ended run, loaded: the program, the launch, the interaction, its questions in deck order and the answers. */
    record Loaded(ProgramView program, RtsSessionRecord launch, StoredInteraction group, List<Question> questions,
            List<Answer> answers) {
    }

    private final ProgramClient programs;
    private final CoordinatorClient coordinators;
    private final BatchRepositoryImpl batches;
    private final QuestionGroupRepositoryImpl groups;
    private final RtsSessionRepositoryImpl rtsSessions;
    private final CassandraOperation cassandra;
    private final AccessPolicy access;
    private final QuestionGroupValidator validator;
    private final ObjectMapper mapper;
    private final ReportBuilder builder;
    private final Timestamps timestamps;
    private final String keyspace;
    /** The interaction of a run, also one linked from another program ("Use existing"), as LAUNCH finds it. */
    private final SourceResolver sources;

    public ReportService(@Qualifier(CachedProgramClient.BEAN) ProgramClient programs, CoordinatorClient coordinators,
            BatchRepositoryImpl batches, QuestionGroupRepositoryImpl groups, RtsSessionRepositoryImpl rtsSessions,
            CassandraOperation cassandra, AccessPolicy access, QuestionGroupValidator validator, ObjectMapper mapper,
            RtsApiSettings settings, SourceResolver sources) {
        this.sources = sources;
        this.programs = programs;
        this.coordinators = coordinators;
        this.batches = batches;
        this.groups = groups;
        this.rtsSessions = rtsSessions;
        this.cassandra = cassandra;
        this.access = access;
        this.validator = validator;
        this.mapper = mapper;
        this.builder = new ReportBuilder(mapper);
        this.timestamps = new Timestamps(settings.timestampFormat());
        this.keyspace = settings.cassandra().keyspace();
    }

    // ---------------------------------------------------------------- the three reports

    /**
     * One CSV file: rts_{batchId}_{rtsQuestionGroupId}_respondents.csv or …_question_results.csv. reportType:
     * RESPONDENTS or QUESTION_RESULTS (400 otherwise, before anything is read).
     */
    public Mono<ApiFile> csv(RequestUser user, RunKey key, String reportType) {
        return Mono.fromCallable(() -> ReportType.parse(reportType))
                .flatMap(type -> load(user, key, null).flatMap(run -> offLoop(() -> {
                    Run meta = new Run(run.program().name(), key.programId(), key.batchId());
                    byte[] content = type == ReportType.RESPONDENTS
                            ? builder.respondentsCsv(meta, run.questions(), run.answers())
                            : builder.questionResultsCsv(meta, run.questions(), run.answers());
                    String name = "rts_" + ReportBuilder.fileNamePart(key.batchId()) + "_"
                            + ReportBuilder.fileNamePart(key.groupId()) + "_" + type.fileSuffix + ".csv";
                    return new ApiFile(name, Constants.MEDIA_TYPE_CSV, content);
                })));
    }

    /** The Reports tab: the run and its question cards (see ReportBuilder.summary). */
    public Mono<Map<String, Object>> summary(RequestUser user, RunKey key) {
        return load(user, key, null)
                .flatMap(run -> offLoop(() -> {
                    Map<String, Object> result = runView(key, run);
                    result.put(Constants.KEY_QUESTIONS, builder.summary(run.questions(), run.answers(),
                            timestamps::format));
                    return result;
                }));
    }

    /**
     * "Who responded" of one question card. questionId: a question of this interaction (404 otherwise). optionId: only
     * for choice questions, one of its options; word: only for word clouds (400 otherwise; not both).
     */
    public Mono<Map<String, Object>> respondents(RequestUser user, RunKey key, String questionId, String optionId,
            String word) {
        return Mono.fromCallable(() -> {
                    validateKey(key);
                    return questionId(questionId, optionId, word);
                })
                .flatMap(qid -> load(user, key, qid).flatMap(run -> offLoop(() -> {
                    Question q = run.questions().stream().filter(x -> x.questionId().equals(qid)).findFirst()
                            .orElseThrow(() -> RtsApiException.notFound(Constants.MSG_QUESTION_NOT_IN_GROUP));
                    checkFilter(q, optionId, word);
                    Map<String, Object> result = ids(key);
                    result.putAll(builder.respondents(q, run.answers(), optionId, word, timestamps::format));
                    return result;
                })));
    }

    // ---------------------------------------------------------------- loading one ended run

    /**
     * Access, the ended run and its data; see the class comment for the checks. questionId: only that question's answers
     * are read ("Who responded"); null = every answer of the run (the tab and the CSVs).
     */
    Mono<Loaded> load(RequestUser user, RunKey key, UUID questionId) {
        return Mono.fromRunnable(() -> validateKey(key))
                .then(Mono.defer(() -> members(user, key.programId())))
                .flatMap(members -> programs.readProgram(key.programId(), key.sessionId())
                        .flatMap(program -> checked(program, () -> {
                            if (program.findOfflineSession(key.sessionId()).isEmpty()) {
                                throw RtsApiException.notFound(Constants.MSG_SESSION_NOT_FOUND);
                            }
                        }))
                        .flatMap(program -> batch(key)
                                .flatMap(batch -> checked(program, () -> requireManager(user, program, members,
                                        batch)))))
                .flatMap(program -> endedRun(key)
                        .flatMap(launch -> group(launch)
                                .flatMap(group -> Mono.zip(groups.findCurrentQuestions(group), answers(key, questionId))
                                        .flatMap(t -> offLoop(() -> new Loaded(program, launch, group,
                                                questions(t.getT1()), t.getT2()))))))
                .switchIfEmpty(Mono.error(RtsApiException::tryAgain));
    }

    private void validateKey(RunKey key) {
        validator.validateRunKey(key.programId(), key.batchId(), key.sessionId(), key.groupId());
    }

    /** The program's coordinators, the caller among them (403); no coordinator role: 403 before cb-ext is called. */
    private Mono<Map<String, String>> members(RequestUser user, String programId) {
        if (!access.hasCoordinatorRole(user)) {
            return Mono.error(RtsApiException.forbidden(Constants.MSG_COORDINATOR_ONLY));
        }
        return coordinators.coordinators(programId, user.token()).defaultIfEmpty(Map.of())
                .flatMap(m -> checked(m, () -> access.requireProgramMember(user, m)));
    }

    private Mono<BatchView> batch(RunKey key) {
        return batches.findBatch(key.programId(), key.batchId())
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_BATCH_NOT_FOUND)));
    }

    /** The same rights as LAUNCH (batchAccess MANAGER), but also after the batch has ended. */
    private void requireManager(RequestUser user, ProgramView program, Map<String, String> members, BatchView batch) {
        switch (access.batchAccess(user, program, members, batch)) {
            case NONE -> throw RtsApiException.forbidden(Constants.MSG_COORDINATOR_ONLY);
            case MEMBER -> throw RtsApiException.forbidden(Constants.MSG_BATCH_MANAGER_ONLY);
            case MANAGER -> log.debug("Report: batch manager: batch={} user={}", batch.batchId(), user.userId());
        }
    }

    /** The launch of the interaction in this batch session, ENDED; never launched or still live: 409. */
    private Mono<RtsSessionRecord> endedRun(RunKey key) {
        return rtsSessions.findRtsSession(key.programId(), key.sessionId(), key.batchId(), key.groupId())
                .filter(l -> Constants.LIVE_STATUS_ENDED.equals(l.liveStatus()))
                .switchIfEmpty(Mono.error(() -> new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.SESSION_NOT_ENDED,
                        Constants.MSG_SESSION_NOT_ENDED)));
    }

    /**
     * The interaction's row: where the launch recorded it (its source: another session, or another program for a
     * "Use existing" link), else found as LAUNCH finds it (SourceResolver).
     */
    private Mono<StoredInteraction> group(RtsSessionRecord launch) {
        Mono<StoredInteraction> found = launch.sourceSessionId() == null ? Mono.empty()
                : groups.findGroup(launch.sourceProgramId() == null ? launch.programId() : launch.sourceProgramId(),
                        launch.sourceSessionId(), launch.groupId());
        return found.switchIfEmpty(Mono.defer(() -> sources.resolve(launch.programId(), launch.sessionId(),
                        launch.batchId(), launch.groupId())))
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_GROUP_NOT_FOUND)));
    }

    /**
     * The saved answers of the run: its rts_response partition, or with questionId only that question's rows
     * (question_id is the first clustering column, so this reads one slice of the partition, not all of it).
     */
    private Mono<List<Answer>> answers(RunKey key, UUID questionId) {
        Map<String, Object> partition = new LinkedHashMap<>();
        partition.put(Constants.PROGRAM_ID, key.programId());
        partition.put(Constants.BATCH_ID, key.batchId());
        partition.put(Constants.SESSION_ID, key.sessionId());
        partition.put(Constants.GROUP_ID, key.groupId());
        if (questionId != null) {
            partition.put(Constants.QUESTION_ID, questionId);
        }
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_RESPONSE, partition, ANSWER_FIELDS, null)
                .map(row -> new Answer((UUID) row.get(Constants.QUESTION_ID), (String) row.get(Constants.USER_ID),
                        (String) row.get(Constants.USER_NAME), (String) row.get(Constants.ANSWER),
                        (Boolean) row.get(Constants.IS_CORRECT), (Instant) row.get(Constants.ANSWERED_ON)))
                .collectList();
    }

    // ---------------------------------------------------------------- views and checks

    private Map<String, Object> runView(RunKey key, Loaded run) {
        Map<String, Object> m = ids(key);
        m.put(Constants.KEY_TITLE, run.group().title());
        m.put(Constants.KEY_LIVE_STATUS, run.launch().liveStatus());
        m.put(Constants.KEY_LAUNCHED_ON, format(run.launch().launchedOn()));
        m.put(Constants.KEY_ENDED_ON, format(run.launch().endedOn()));
        m.put(Constants.KEY_QUESTION_COUNT, run.questions().size());
        m.put(Constants.KEY_RESPONDER_COUNT, ReportBuilder.responders(run.answers()));
        return m;
    }

    private static Map<String, Object> ids(RunKey key) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_PROGRAM_ID, key.programId());
        m.put(Constants.KEY_BATCH_ID, key.batchId());
        m.put(Constants.KEY_SESSION_ID, key.sessionId());
        m.put(Constants.KEY_GROUP_ID, key.groupId());
        return m;
    }

    private String format(Instant when) {
        return when == null ? null : timestamps.format(when);
    }

    /** questionId a UUID; optionId and word well formed and not both. */
    private static UUID questionId(String questionId, String optionId, String word) {
        UUID id;
        try {
            id = questionId == null ? null : UUID.fromString(questionId.strip());
        } catch (IllegalArgumentException e) {
            id = null;
        }
        if (id == null) {
            throw RtsApiException.invalid(String.format(Constants.VAL_REPORT_QUESTION_ID, Constants.KEY_QUESTION_ID));
        }
        if (optionId != null && word != null) {
            throw RtsApiException.invalid(Constants.VAL_REPORT_OPTION_OR_WORD);
        }
        if (optionId != null && !QuestionGroupValidator.OPTION_ID.matcher(optionId).matches()) {
            throw RtsApiException.invalid(String.format(Constants.VAL_REPORT_OPTION_ID, Constants.KEY_OPTION_ID));
        }
        if (word != null && (word.isBlank() || word.length() > Constants.MAX_REPORT_WORD_LENGTH)) {
            throw RtsApiException.invalid(String.format(Constants.VAL_REPORT_WORD, Constants.KEY_WORD,
                    Constants.MAX_REPORT_WORD_LENGTH));
        }
        return id;
    }

    /** optionId only for choice questions and one of theirs (404 otherwise); word only for word clouds. */
    private static void checkFilter(Question q, String optionId, String word) {
        if (optionId != null) {
            if (!q.type().isChoice()) {
                throw RtsApiException.invalid(Constants.VAL_REPORT_OPTION_CHOICE_ONLY);
            }
            if (q.options().stream().noneMatch(o -> o.id().equals(optionId))) {
                throw RtsApiException.notFound(Constants.MSG_OPTION_NOT_FOUND);
            }
        }
        if (word != null && q.type() != QuestionType.WORD_CLOUD) {
            throw RtsApiException.invalid(Constants.VAL_REPORT_WORD_CLOUD_ONLY);
        }
    }

    /** The stored questions as the reports show them, numbered in deck order (1, 2, …). */
    private List<Question> questions(List<StoredQuestion> stored) {
        List<Question> questions = new ArrayList<>();
        for (StoredQuestion q : stored) {
            questions.add(question(questions.size() + 1, q));
        }
        return questions;
    }

    /** A stored question: text, image, options (text, else image URL, else id) and correct options. */
    private Question question(int no, StoredQuestion q) {
        JsonNode body;
        try {
            body = mapper.readTree(q.body());
        } catch (IOException | IllegalArgumentException e) {
            log.error("Report: stored question body could not be read: question={}", q.questionId());
            throw RtsApiException.serverError(Constants.MSG_BODY_NOT_READ);
        }
        List<Option> options = new ArrayList<>();
        for (JsonNode o : body.path(Constants.KEY_OPTIONS)) {
            String id = o.path(Constants.KEY_ID).asText("");
            String text = text(o, Constants.KEY_TEXT);
            String image = text(o, Constants.KEY_IMAGE_URL);
            options.add(new Option(id, text != null ? text : image != null ? image : id, text, image));
        }
        Set<String> correct = new LinkedHashSet<>();
        body.path(Constants.KEY_CORRECT_OPTION_IDS).forEach(c -> correct.add(c.asText()));
        QuestionType type = QuestionType.parse(q.type()).orElseThrow(() -> {
            log.error("Report: stored question type unknown: question={} type={}", q.questionId(), q.type());
            return RtsApiException.serverError(Constants.MSG_BODY_NOT_READ);
        });
        return new Question(no, q.questionId(), type, q.mode(), body.path(Constants.KEY_TEXT).asText(""),
                text(body, Constants.KEY_QUESTION_IMAGE_URL), List.copyOf(options), Set.copyOf(correct));
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return v == null || v.isNull() || v.asText("").isBlank() ? null : v.asText();
    }

    private static <T> Mono<T> offLoop(java.util.concurrent.Callable<T> work) {
        return Mono.fromCallable(work).subscribeOn(Schedulers.boundedElastic());
    }

    private static <T> Mono<T> checked(T value, Runnable check) {
        return Mono.fromCallable(() -> {
            check.run();
            return value;
        });
    }
}
