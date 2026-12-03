package com.igot.cb.rtsapi.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.model.CreateGroupBody;
import com.igot.cb.rtsapi.model.NewGroup;
import com.igot.cb.rtsapi.model.NewGroup.NewQuestion;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository.GroupRow;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository.QuestionRow;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer.GroupDocument;
import com.igot.cb.rtsapi.support.IdGenerator;
import com.igot.cb.rtsapi.validation.QuestionGroupValidator;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * Question groups: #1 Create (Content Creator, program session). The group and its questions are saved together (one
 * logged batch); the portal then adds the group to the session's sessionResources (content update). No
 * rts_session_link row is written at create: that row is created only at Launch.
 */
@Service
public class QuestionGroupService {

    private static final Logger log = LoggerFactory.getLogger(QuestionGroupService.class);

    private final QuestionGroupValidator validator;
    private final ProgramClient programs;
    private final AccessPolicy access;
    private final QuestionGroupRepository repository;
    private final QuestionGroupIndexer indexer;
    private final IdGenerator ids;
    private final ObjectMapper mapper;
    private final int maxResourcesPerSession;

    public QuestionGroupService(QuestionGroupValidator validator, ProgramClient programs, AccessPolicy access,
            QuestionGroupRepository repository, QuestionGroupIndexer indexer, IdGenerator ids, ObjectMapper mapper,
            RtsApiSettings settings) {
        this.validator = validator;
        this.programs = programs;
        this.access = access;
        this.repository = repository;
        this.indexer = indexer;
        this.ids = ids;
        this.mapper = mapper;
        this.maxResourcesPerSession = settings.limits().maxResourcesPerSession();
    }

    /**
     * Result fields as in the contract: groupId, programId, sessionId, batchId, questionCount, updatedOn and questions
     * (with their new questionIds, so the editor can send a partial update straight away).
     */
    public Mono<Map<String, Object>> create(RequestUser user, CreateGroupBody.Request request) {
        return Mono.fromCallable(() -> validator.validateCreate(request))
                .flatMap(group -> {
                    if (group.batchId() != null) {
                        // needs the batch-coordinator check (KB-16471)
                        return Mono.error(RtsApiException.forbidden(
                                Constants.MSG_BATCH_CREATE_NOT_AVAILABLE));
                    }
                    return programs.readDraftHierarchy(group.programId())
                            .flatMap(program -> save(user, group, program));
                });
    }

    private Mono<Map<String, Object>> save(RequestUser user, NewGroup group, ProgramView program) {
        access.requireContentCreator(user, program);
        ProgramView.Session session = program.findOfflineSession(group.sessionId())
                .orElseThrow(() -> RtsApiException.notFound(Constants.MSG_SESSION_NOT_FOUND));
        if (session.resourceCount() >= maxResourcesPerSession) {
            throw new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.RESOURCE_LIMIT_REACHED,
                    String.format(Constants.MSG_SESSION_RESOURCE_LIMIT, maxResourcesPerSession));
        }
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        String groupId = ids.groupId();
        GroupRow row = new GroupRow(group.programId(), group.sessionId(), groupId, group.batchId(), group.title(),
                group.description(), null, Constants.STATUS_ACTIVE, user.userId(), now);
        List<QuestionRow> rows = new ArrayList<>();
        List<Map<String, Object>> questions = new ArrayList<>();
        for (NewQuestion q : group.questions()) {
            UUID questionId = ids.questionId();
            rows.add(new QuestionRow(questionId, q.type().name(), q.mode(), body(q), q.maxChars()));
            questions.add(view(questionId, q));
        }
        GroupDocument doc = new GroupDocument(groupId, group.programId(), group.sessionId(), group.batchId(),
                group.title(), group.description(), Constants.STATUS_ACTIVE, user.userId(), now, now);
        // the library index is written after the response (not awaited, non-blocking); it never fails the call
        return repository.create(row, rows)
                .doOnSuccess(v -> indexer.index(doc).subscribe())
                .then(Mono.fromSupplier(() -> {
                    log.info("Question group created: group={} program={} session={} questions={} by={}", groupId,
                            group.programId(), group.sessionId(), rows.size(), user.userId());
                    Map<String, Object> result = new LinkedHashMap<>();
                    result.put(Constants.KEY_GROUP_ID, groupId);
                    result.put(Constants.KEY_PROGRAM_ID, group.programId());
                    result.put(Constants.KEY_SESSION_ID, group.sessionId());
                    result.put(Constants.KEY_BATCH_ID, group.batchId());
                    result.put(Constants.KEY_QUESTION_COUNT, questions.size());
                    result.put(Constants.KEY_UPDATED_ON, now.toString());
                    result.put(Constants.KEY_QUESTIONS, questions);
                    return result;
                }));
    }

    /** A question as returned to the caller (same shape as #2 Read). */
    private static Map<String, Object> view(UUID questionId, NewQuestion q) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_QUESTION_ID, questionId.toString());
        m.put(Constants.KEY_TYPE, q.type().name());
        m.put(Constants.KEY_MODE, q.mode());
        m.put(Constants.KEY_TEXT, q.text());
        m.put(Constants.KEY_QUESTION_IMAGE_URL, q.imageUrl());
        List<Map<String, Object>> options = new ArrayList<>();
        for (NewGroup.Option o : q.options()) {
            Map<String, Object> om = new LinkedHashMap<>();
            om.put(Constants.KEY_ID, o.id());
            om.put(Constants.KEY_TEXT, o.text());
            om.put(Constants.KEY_IMAGE_URL, o.imageUrl());
            options.add(om);
        }
        m.put(Constants.KEY_OPTIONS, options);
        m.put(Constants.KEY_CORRECT_OPTION_IDS, q.correctOptionIds());
        m.put(Constants.KEY_MAX_CHARS, q.maxChars());
        return m;
    }

    /**
     * rts_question.body: {text, questionImageUrl?, options[{id, text, imageUrl?}], correctOptionIds} for choice types,
     * {text, questionImageUrl?} for free text. Image fields are written only when set.
     */
    private String body(NewQuestion q) {
        Map<String, Object> b = new LinkedHashMap<>();
        b.put(Constants.KEY_TEXT, q.text());
        if (q.imageUrl() != null) {
            b.put(Constants.KEY_QUESTION_IMAGE_URL, q.imageUrl());
        }
        if (q.type().isChoice()) {
            List<Map<String, String>> options = new ArrayList<>();
            for (NewGroup.Option o : q.options()) {
                Map<String, String> om = new LinkedHashMap<>();
                om.put(Constants.KEY_ID, o.id());
                om.put(Constants.KEY_TEXT, o.text());
                if (o.imageUrl() != null) {
                    om.put(Constants.KEY_IMAGE_URL, o.imageUrl());
                }
                options.add(om);
            }
            b.put(Constants.KEY_OPTIONS, options);
            b.put(Constants.KEY_CORRECT_OPTION_IDS, q.correctOptionIds());
        }
        try {
            return mapper.writeValueAsString(b);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(Constants.MSG_BODY_NOT_WRITTEN, e);
        }
    }
}
