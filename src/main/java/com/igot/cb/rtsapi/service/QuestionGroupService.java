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
import com.igot.cb.rtsapi.model.GroupSearch;
import com.igot.cb.rtsapi.model.GroupUpdate;
import com.igot.cb.rtsapi.model.NewGroup;
import com.igot.cb.rtsapi.model.NewGroup.NewQuestion;
import com.igot.cb.rtsapi.model.SearchGroupBody;
import com.igot.cb.rtsapi.model.UpdateGroupBody;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository.GroupChange;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository.GroupRow;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository.QuestionRow;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository.StoredGroup;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository.StoredQuestion;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer.GroupDocument;
import com.igot.cb.rtsapi.search.QuestionGroupSearch;
import com.igot.cb.rtsapi.support.IdGenerator;
import com.igot.cb.rtsapi.support.Timestamps;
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
 * Question groups: #1 Create, #2 Read, #3 Update, #4 Delete (Content Creator, program session). The group and its
 * questions are saved together (one logged batch); the portal then adds the group to the session's sessionResources
 * (content update). No rts_session_link row is written here: that row is created only at Launch, and from then on the
 * interaction is locked (no update or delete; it can still be read and copied).
 */
@Service
public class QuestionGroupService {

    private static final Logger log = LoggerFactory.getLogger(QuestionGroupService.class);

    private final QuestionGroupValidator validator;
    private final ProgramClient programs;
    private final AccessPolicy access;
    private final QuestionGroupRepository repository;
    private final QuestionGroupIndexer indexer;
    private final QuestionGroupSearch library;
    private final IdGenerator ids;
    private final ObjectMapper mapper;
    private final int maxResourcesPerSession;
    private final Timestamps timestamps;

    public QuestionGroupService(QuestionGroupValidator validator, ProgramClient programs, AccessPolicy access,
            QuestionGroupRepository repository, QuestionGroupIndexer indexer, QuestionGroupSearch library, IdGenerator ids,
            ObjectMapper mapper, RtsApiSettings settings) {
        this.validator = validator;
        this.programs = programs;
        this.access = access;
        this.repository = repository;
        this.indexer = indexer;
        this.library = library;
        this.ids = ids;
        this.mapper = mapper;
        this.maxResourcesPerSession = settings.limits().maxResourcesPerSession();
        this.timestamps = new Timestamps(settings.timestampFormat());
    }

    /**
     * #2 Read: one interaction with its ACTIVE questions in creation order. Only a Content Creator of the program may
     * read it (checked against the program's draft hierarchy first, so nothing is revealed to others). locked = the
     * interaction has been launched in a batch of this session (then it can no longer be edited, only copied).
     * Errors: 400 ids, 403 not a creator, 404 program / interaction not found, 409 RTS_GROUP_DELETED, 503.
     */
    public Mono<Map<String, Object>> read(RequestUser user, String programId, String sessionId, String groupId) {
        // ids are checked before anything is called with them (defer: the program read is built only after that)
        return Mono.fromRunnable(() -> validator.validateGroupKey(programId, sessionId, groupId))
                .then(Mono.defer(() -> programs.readDraftHierarchy(programId)))
                .flatMap(program -> {
                    access.requireContentCreator(user, program);
                    log.debug("Read: content creator check passed: program={} user={}", programId, user.userId());
                    return repository.findGroup(programId, sessionId, groupId);
                })
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_GROUP_NOT_FOUND)))
                .flatMap(group -> {
                    log.debug("Read: interaction found: group={} status={}", groupId, group.status());
                    if (Constants.STATUS_DELETED.equals(group.status())) {
                        return Mono.error(deleted());
                    }
                    return Mono.zip(
                            repository.findQuestions(programId, groupId)
                                    .filter(q -> Constants.STATUS_ACTIVE.equals(q.status()))
                                    .map(q -> storedView(group, q)).collectList(),
                            repository.isLaunched(programId, sessionId, groupId))
                            .map(t -> groupView(group, t.getT1(), t.getT2()));
                });
    }

    /**
     * #3 Update (full question list): the list sent replaces the questions, which get new questionIds. Checks, in order:
     * ids and body (same question rules as create) → Content Creator of the program → interaction exists (404), is
     * not deleted (409 RTS_GROUP_DELETED), not launched (409 RTS_GROUP_LOCKED), and unchanged since the caller's read
     * (updatedOn; 409 RTS_CONFLICT). Then one logged batch: the group row, the old questions DELETED, the new ones
     * ACTIVE.
     */
    public Mono<Map<String, Object>> update(RequestUser user, String programId, String groupId,
            UpdateGroupBody.Request request) {
        return Mono.fromCallable(() -> validator.validateUpdate(programId, groupId, request))
                .flatMap(change -> findForChange(user, change.programId(), change.sessionId(), change.groupId())
                        .flatMap(group -> {
                            if (Constants.STATUS_DELETED.equals(group.status())) {
                                return Mono.error(deleted());
                            }
                            return requireNotLaunched(group).then(Mono.defer(() -> {
                                if (!change.expectedUpdatedOn().equals(group.updatedOn())) {
                                    log.debug("Update: version mismatch: group={} sent={} stored={}",
                                            group.groupId(), change.expectedUpdatedOn(), group.updatedOn());
                                    return Mono.error(new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.CONFLICT,
                                            Constants.MSG_GROUP_CHANGED));
                                }
                                return replace(user, group, change);
                            }));
                        }));
    }

    private Mono<Map<String, Object>> replace(RequestUser user, StoredGroup group, GroupUpdate change) {
        Instant now = nextVersion(group.updatedOn());
        List<QuestionRow> rows = new ArrayList<>();
        List<Map<String, Object>> questions = new ArrayList<>();
        for (NewQuestion q : change.questions()) {
            UUID questionId = ids.questionId();
            rows.add(new QuestionRow(questionId, q.type().name(), q.mode(), body(q), q.maxChars()));
            questions.add(view(questionId, q));
        }
        GroupChange row = new GroupChange(group.programId(), group.sessionId(), group.groupId(), change.title(),
                change.description(), user.userId(), now);
        GroupDocument doc = new GroupDocument(group.groupId(), group.programId(), group.sessionId(), group.batchId(),
                change.title(), change.description(), Constants.STATUS_ACTIVE, group.createdBy(), group.createdOn(),
                now);
        return repository.findQuestions(group.programId(), group.groupId())
                .filter(q -> Constants.STATUS_ACTIVE.equals(q.status()))
                .map(StoredQuestion::questionId)
                .collectList()
                .flatMap(replaced -> repository.update(row, replaced, rows)
                        .doOnSuccess(v -> indexer.index(doc).subscribe())
                        .then(Mono.fromSupplier(() -> {
                            log.info("Question group updated: group={} program={} session={} questions={} "
                                    + "replaced={} by={}", group.groupId(), group.programId(), group.sessionId(),
                                    rows.size(), replaced.size(), user.userId());
                            return result(group.groupId(), group.programId(), group.sessionId(), group.batchId(),
                                    now, questions);
                        })));
    }

    /**
     * #4 Delete (soft): status DELETED; questions and past results stay. Deleting an already deleted interaction
     * returns the same result (safe to retry). Checks: ids → Content Creator of the program → exists (404) → not
     * launched (409 RTS_GROUP_LOCKED). The portal removes it from the session's sessionResources itself.
     */
    public Mono<Map<String, Object>> delete(RequestUser user, String programId, String sessionId, String groupId) {
        return Mono.fromRunnable(() -> validator.validateGroupKey(programId, sessionId, groupId))
                .then(Mono.defer(() -> findForChange(user, programId, sessionId, groupId)))
                .flatMap(group -> {
                    if (Constants.STATUS_DELETED.equals(group.status())) {
                        return Mono.just(deletedResult(groupId));
                    }
                    Instant now = nextVersion(group.updatedOn());
                    GroupDocument doc = new GroupDocument(groupId, programId, sessionId, group.batchId(),
                            group.title(), group.description(), Constants.STATUS_DELETED, group.createdBy(),
                            group.createdOn(), now);
                    return requireNotLaunched(group)
                            .then(Mono.defer(() -> repository.markDeleted(programId, sessionId, groupId,
                                    user.userId(), now)))
                            .doOnSuccess(v -> indexer.index(doc).subscribe())
                            .then(Mono.fromSupplier(() -> {
                                log.info("Question group deleted: group={} program={} session={} by={}", groupId,
                                        programId, sessionId, user.userId());
                                return deletedResult(groupId);
                            }));
                });
    }

    /**
     * Program access first (so nothing is revealed to others), then the interaction (404 if there is none). Called
     * only after the ids are validated; defer: the program read is built when this step is reached.
     */
    private Mono<StoredGroup> findForChange(RequestUser user, String programId, String sessionId, String groupId) {
        return Mono.defer(() -> programs.readDraftHierarchy(programId))
                .flatMap(program -> {
                    access.requireContentCreator(user, program);
                    log.debug("Change: content creator check passed: program={} user={}", programId, user.userId());
                    return repository.findGroup(programId, sessionId, groupId);
                })
                .doOnNext(g -> log.debug("Change: interaction found: group={} status={} updatedOn={}", groupId,
                        g.status(), g.updatedOn()))
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_GROUP_NOT_FOUND)));
    }

    /**
     * #6 Search (library): the program's ACTIVE program-level interactions, newest first, from Elasticsearch. Only a
     * Content Creator of the program may list them (checked against the program's draft hierarchy before the index is
     * queried, so another program's interactions can't be listed by changing programId). filters.createdBy narrows
     * the list to one user's interactions; it reveals nothing more, as the caller may already list them all. Errors: 400, 403, 404 program, 503 (content-service or Elasticsearch unavailable).
     */
    public Mono<Map<String, Object>> search(RequestUser user, SearchGroupBody.Request request) {
        return Mono.fromCallable(() -> validator.validateSearch(request))
                .flatMap(q -> programs.readDraftHierarchy(q.programId())
                        .flatMap(program -> {
                            access.requireContentCreator(user, program);
                            log.debug("Search: program={} createdBy={} page={} limit={}", q.programId(), q.createdBy(), q.page(),
                                    q.limit());
                            return library.search(q.programId(), q.createdBy(), q.from(), q.limit());
                        })
                        .map(page -> searchResult(page, q)));
    }

    private Map<String, Object> searchResult(QuestionGroupSearch.Page page, GroupSearch q) {
        List<Map<String, Object>> items = new ArrayList<>();
        for (QuestionGroupSearch.Hit h : page.items()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put(Constants.KEY_GROUP_ID, h.groupId());
            m.put(Constants.KEY_TITLE, h.title());
            m.put(Constants.KEY_SESSION_ID, h.sessionId());
            m.put(Constants.KEY_CREATED_BY, h.createdBy());
            m.put(Constants.KEY_CREATED_ON, timestamps.format(h.createdOn()));
            items.add(m);
        }
        log.debug("Search: program={} total={} returned={}", q.programId(), page.totalCount(), items.size());
        Map<String, Object> result = new LinkedHashMap<>();
        result.put(Constants.KEY_TOTAL_COUNT, page.totalCount());
        result.put(Constants.KEY_ITEMS, items);
        return result;
    }

    private Mono<Void> requireNotLaunched(StoredGroup g) {
        return repository.isLaunched(g.programId(), g.sessionId(), g.groupId())
                .doOnNext(launched -> log.debug("Launched check: group={} launched={}", g.groupId(), launched))
                .flatMap(launched -> launched
                        ? Mono.<Void>error(new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.GROUP_LOCKED,
                                Constants.MSG_GROUP_LOCKED))
                        : Mono.<Void>empty());
    }

    private static RtsApiException deleted() {
        return new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.GROUP_DELETED, Constants.MSG_GROUP_DELETED);
    }

    /** The new updated_on (also the version a later update must send): now, and always later than the current one. */
    private static Instant nextVersion(Instant current) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        return current != null && !now.isAfter(current) ? current.plusMillis(1) : now;
    }

    private static Map<String, Object> deletedResult(String groupId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_GROUP_ID, groupId);
        m.put(Constants.KEY_STATUS, Constants.STATUS_DELETED);
        return m;
    }

    /** The create / update result: groupId, programId, sessionId, batchId, questionCount, updatedOn, questions. */
    private Map<String, Object> result(String groupId, String programId, String sessionId, String batchId,
            Instant updatedOn, List<Map<String, Object>> questions) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put(Constants.KEY_GROUP_ID, groupId);
        result.put(Constants.KEY_PROGRAM_ID, programId);
        result.put(Constants.KEY_SESSION_ID, sessionId);
        result.put(Constants.KEY_BATCH_ID, batchId);
        result.put(Constants.KEY_QUESTION_COUNT, questions.size());
        result.put(Constants.KEY_UPDATED_ON, timestamps.format(updatedOn));
        result.put(Constants.KEY_QUESTIONS, questions);
        return result;
    }

    private Map<String, Object> groupView(StoredGroup g, List<Map<String, Object>> questions, boolean locked) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_GROUP_ID, g.groupId());
        m.put(Constants.KEY_PROGRAM_ID, g.programId());
        m.put(Constants.KEY_SESSION_ID, g.sessionId());
        m.put(Constants.KEY_BATCH_ID, g.batchId());
        m.put(Constants.KEY_TITLE, g.title());
        m.put(Constants.KEY_DESCRIPTION, g.description());
        m.put(Constants.KEY_STATUS, g.status());
        m.put(Constants.KEY_SOURCE_GROUP_ID, g.sourceGroupId());
        m.put(Constants.KEY_CREATED_BY, g.createdBy());
        m.put(Constants.KEY_CREATED_ON, timestamps.format(g.createdOn()));
        m.put(Constants.KEY_UPDATED_ON, timestamps.format(g.updatedOn()));
        m.put(Constants.KEY_LOCKED, locked);
        m.put(Constants.KEY_QUESTION_COUNT, questions.size());
        m.put(Constants.KEY_QUESTIONS, questions);
        return m;
    }

    /**
     * A stored question (columns + body JSON) in the same shape as create returns. A body that can't be parsed is bad
     * stored data: logged with its keys (not its content) and returned as a 500 with a safe message.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> storedView(StoredGroup group, StoredQuestion q) {
        Map<String, Object> body;
        try {
            body = mapper.readValue(q.body(), Map.class);
        } catch (JsonProcessingException e) {
            log.error("Stored question body could not be parsed: program={} group={} question={} error={}",
                    group.programId(), group.groupId(), q.questionId(), e.getOriginalMessage());
            throw RtsApiException.serverError(Constants.MSG_BODY_NOT_READ);
        }
        List<Map<String, Object>> options = new ArrayList<>();
        Object stored = body.get(Constants.KEY_OPTIONS);
        if (stored instanceof List<?> list) {
            for (Object o : list) {
                Map<String, Object> om = (Map<String, Object>) o;
                options.add(optionView((String) om.get(Constants.KEY_ID), (String) om.get(Constants.KEY_TEXT),
                        (String) om.get(Constants.KEY_IMAGE_URL)));
            }
        }
        Object correct = body.get(Constants.KEY_CORRECT_OPTION_IDS);
        return questionView(q.questionId(), q.type(), q.mode(), (String) body.get(Constants.KEY_TEXT),
                (String) body.get(Constants.KEY_QUESTION_IMAGE_URL), options,
                correct instanceof List<?> c ? (List<String>) c : List.of(), q.maxChars());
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
                    return result(groupId, group.programId(), group.sessionId(), group.batchId(), now, questions);
                }));
    }

    /** A new question as returned to the caller (same shape as #2 Read). */
    private static Map<String, Object> view(UUID questionId, NewQuestion q) {
        List<Map<String, Object>> options = new ArrayList<>();
        for (NewGroup.Option o : q.options()) {
            options.add(optionView(o.id(), o.text(), o.imageUrl()));
        }
        return questionView(questionId, q.type().name(), q.mode(), q.text(), q.imageUrl(), options,
                q.correctOptionIds(), q.maxChars());
    }

    /** The question shape every API returns: questionId, type, mode, text, questionImageUrl, options, correctOptionIds, maxChars. */
    static Map<String, Object> questionView(UUID questionId, String type, String mode, String text, String imageUrl,
            List<Map<String, Object>> options, List<String> correctOptionIds, Integer maxChars) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.KEY_QUESTION_ID, questionId.toString());
        m.put(Constants.KEY_TYPE, type);
        m.put(Constants.KEY_MODE, mode);
        m.put(Constants.KEY_TEXT, text);
        m.put(Constants.KEY_QUESTION_IMAGE_URL, imageUrl);
        m.put(Constants.KEY_OPTIONS, options);
        m.put(Constants.KEY_CORRECT_OPTION_IDS, correctOptionIds);
        m.put(Constants.KEY_MAX_CHARS, maxChars);
        return m;
    }

    static Map<String, Object> optionView(String id, String text, String imageUrl) {
        Map<String, Object> om = new LinkedHashMap<>();
        om.put(Constants.KEY_ID, id);
        om.put(Constants.KEY_TEXT, text);
        om.put(Constants.KEY_IMAGE_URL, imageUrl);
        return om;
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
            log.error("Question body could not be serialised: type={} error={}", q.type(), e.getOriginalMessage());
            throw RtsApiException.serverError(Constants.MSG_BODY_NOT_WRITTEN);
        }
    }
}
