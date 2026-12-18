package com.igot.cb.rtsapi.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.CachedProgramClient;
import com.igot.cb.rtsapi.integration.CoordinatorClient;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.model.CopyGroupBody;
import com.igot.cb.rtsapi.model.CreateGroupBody;
import com.igot.cb.rtsapi.model.GroupCopy;
import com.igot.cb.rtsapi.model.GroupPatch;
import com.igot.cb.rtsapi.model.GroupSearch;
import com.igot.cb.rtsapi.model.GroupUpdate;
import com.igot.cb.rtsapi.model.NewGroup;
import com.igot.cb.rtsapi.model.NewGroup.NewQuestion;
import com.igot.cb.rtsapi.model.PatchGroupBody;
import com.igot.cb.rtsapi.model.SearchGroupBody;
import com.igot.cb.rtsapi.model.UpdateGroupBody;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.InteractionChange;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.GroupRow;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.QuestionRow;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredInteraction;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredQuestion;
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
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * Question groups: #1 Create, #2 Read, #3 Update, #4 Delete, #5 Copy, #6 Search. Content Creators work on program-level
 * interactions (no batchId); a Program Coordinator or trainer works on interactions of the batches they manage
 * (batchId set; see AccessPolicy.batchAccess) and may read the program-level ones. The group and its
 * questions are saved together (one logged batch); the portal then adds the group to the session's sessionResources
 * (content update). No rts_session_link row is written here: that row is created only at Launch, and from then on the
 * interaction is locked (no update or delete; it can still be read and copied).
 */
@Service
public class QuestionGroupService {

    private static final Logger log = LoggerFactory.getLogger(QuestionGroupService.class);

    private final QuestionGroupValidator validator;
    /** Program and session read fresh from content-service: create, edit, delete, copy. */
    private final ProgramClient programs;
    /**
     * Same reads through the per-pod in-memory cache (program 5m, session 1m): #2 Read and #6 Search, which use the
     * program only for access checks, so a change reaches them within the cache time.
     */
    private final ProgramClient cachedPrograms;
    private final AccessPolicy access;
    private final QuestionGroupRepositoryImpl repository;
    private final QuestionGroupIndexer indexer;
    private final QuestionGroupSearch library;
    private final IdGenerator ids;
    private final ObjectMapper mapper;
    private final CoordinatorClient coordinators;
    /** The interaction a session uses, also one linked from another program (#2 Read). */
    private final SourceResolver sources;
    private final BatchRepositoryImpl batches;
    private final RtsSessionRepositoryImpl rtsSessions;
    private final int maxResourcesPerSession;
    private final int maxResourcesPerBatchSession;
    private final int maxTitleLength;
    private final int maxQuestions;
    private final Timestamps timestamps;

    /** One program client for every call (no separate cache for Read and Search). */
    public QuestionGroupService(QuestionGroupValidator validator, ProgramClient programs, AccessPolicy access,
            QuestionGroupRepositoryImpl repository, QuestionGroupIndexer indexer, QuestionGroupSearch library, IdGenerator ids,
            ObjectMapper mapper, RtsApiSettings settings, CoordinatorClient coordinators, BatchRepositoryImpl batches,
            SourceResolver sources, RtsSessionRepositoryImpl rtsSessions) {
        this(validator, programs, programs, access, repository, indexer, library, ids, mapper, settings, coordinators,
                batches, sources, rtsSessions);
    }

    @Autowired
    public QuestionGroupService(QuestionGroupValidator validator, ProgramClient programs,
            @Qualifier(CachedProgramClient.BEAN) ProgramClient cachedPrograms, AccessPolicy access,
            QuestionGroupRepositoryImpl repository, QuestionGroupIndexer indexer, QuestionGroupSearch library, IdGenerator ids,
            ObjectMapper mapper, RtsApiSettings settings, CoordinatorClient coordinators, BatchRepositoryImpl batches,
            SourceResolver sources, RtsSessionRepositoryImpl rtsSessions) {
        this.validator = validator;
        this.programs = programs;
        this.cachedPrograms = cachedPrograms;
        this.access = access;
        this.repository = repository;
        this.indexer = indexer;
        this.library = library;
        this.ids = ids;
        this.mapper = mapper;
        this.coordinators = coordinators;
        this.batches = batches;
        this.sources = sources;
        this.rtsSessions = rtsSessions;
        this.maxResourcesPerSession = settings.limits().maxResourcesPerSession();
        this.maxResourcesPerBatchSession = settings.coordination().maxResourcesPerBatchSession();
        this.maxTitleLength = settings.limits().maxTitleLength();
        this.maxQuestions = settings.limits().maxQuestions();
        this.timestamps = new Timestamps(settings.timestampFormat());
    }

    /**
     * #2 Read: one interaction with its ACTIVE questions in creation order. Program access is checked first (Content
     * Creator, or coordinator / trainer of the program), so nothing is revealed to others. Then by the interaction: a
     * program-level one may be read by both (read-only for coordinators); a batch one by every coordinator / trainer of
     * the program (also after the batch has ended), not by Content Creators. locked = LOCKED (launched in any batch session) or launched in a batch of this session (then it can no
     * longer be edited, only copied). Errors: 400 ids, 403, 404 program / interaction / batch, 409 RTS_GROUP_DELETED,
     * 503.
     * <p>programId / sessionId may also be where the interaction is used rather than where it lives (another session of
     * the program, or a link from another program, "Use existing"); batchId (optional) is then the batch whose metadata
     * links it. See findReadable.
     * <p>With batchId, the run there is added for the lobby: liveStatus (NOT_STARTED when never launched in that batch
     * session, LIVE, ENDED), launchedOn, endedOn, endReason, from rts_session_link by the ids sent (where it runs, so
     * each program / batch using the interaction has its own). Without batchId these are left out.
     */
    public Mono<Map<String, Object>> read(RequestUser user, String programId, String sessionId, String batchIdSent,
            String groupId) {
        // "" is no batch, as for the validator: no batch link looked at and no run fields
        String batchId = batchIdSent == null || batchIdSent.isEmpty() ? null : batchIdSent;
        // ids are checked before anything is called with them (defer: the program read is built only after that)
        return Mono.fromRunnable(() -> validator.validateReadKey(programId, sessionId, batchId, groupId))
                .then(Mono.defer(() -> findReadable(user, programId, sessionId, batchId, groupId)))
                .flatMap(group -> {
                    log.debug("Read: interaction found: group={} status={}", groupId, group.status());
                    if (Constants.STATUS_DELETED.equals(group.status())) {
                        return Mono.error(deleted());
                    }
                    return Mono.zip(
                            repository.findCurrentQuestions(group)
                                    .map(qs -> qs.stream().map(q -> storedView(group, q)).toList()),
                            Constants.STATUS_LOCKED.equals(group.status()) ? Mono.just(true)
                                    : repository.isLaunched(group.programId(), group.sessionId(), groupId))
                            .map(t -> groupView(group, t.getT1(), t.getT2()))
                            .flatMap(view -> batchId == null ? Mono.just(view)
                                    : withRun(view, programId, sessionId, batchId, groupId));
                });
    }

    /** The interaction's run in this batch session (see read); no launch row = NOT_STARTED. */
    private Mono<Map<String, Object>> withRun(Map<String, Object> view, String programId, String sessionId,
            String batchId, String groupId) {
        return rtsSessions.findRtsSession(programId, sessionId, batchId, groupId)
                .map(l -> run(view, l.liveStatus(), l.launchedOn(), l.endedOn(), l.endReason()))
                .defaultIfEmpty(view)
                .map(v -> v.containsKey(Constants.KEY_LIVE_STATUS) ? v
                        : run(v, Constants.LIVE_STATUS_NOT_STARTED, null, null, null));
    }

    private Map<String, Object> run(Map<String, Object> view, String liveStatus, Instant launchedOn, Instant endedOn,
            String endReason) {
        view.put(Constants.KEY_LIVE_STATUS, liveStatus);
        view.put(Constants.KEY_LAUNCHED_ON, timestamps.format(launchedOn));
        view.put(Constants.KEY_ENDED_ON, timestamps.format(endedOn));
        view.put(Constants.KEY_END_REASON, endReason);
        return view;
    }

    /**
     * #3 Update (full question list): the list sent replaces the questions, which get new questionIds. Checks, in order:
     * ids and body (same question rules as create) → Content Creator of the program → interaction exists (404), is
     * not deleted (409 RTS_GROUP_DELETED), not launched (409 RTS_GROUP_LOCKED), and unchanged since the caller's read
     * (updatedOn; 409 RTS_CONFLICT). Then the save itself, guarded in Cassandra (see QuestionGroupRepositoryImpl.update):
     * of simultaneous saves of the same version, on any pods, exactly one gets through; the others get 409
     * RTS_CONFLICT (or RTS_GROUP_DELETED when a delete got there first) and write nothing.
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

    private Mono<Map<String, Object>> replace(RequestUser user, StoredInteraction group, GroupUpdate change) {
        Instant now = nextVersion(group.updatedOn());
        List<QuestionRow> rows = new ArrayList<>();
        List<Map<String, Object>> questions = new ArrayList<>();
        for (NewQuestion q : change.questions()) {
            UUID questionId = ids.questionId();
            rows.add(new QuestionRow(questionId, q.type().name(), q.mode(), body(q), q.maxChars()));
            questions.add(view(questionId, q));
        }
        InteractionChange row = new InteractionChange(group.programId(), group.sessionId(), group.groupId(),
                change.title(),
                change.description(), user.userId(), now);
        GroupDocument doc = new GroupDocument(group.groupId(), group.programId(), group.sessionId(), group.batchId(),
                change.title(), change.description(), Constants.STATUS_ACTIVE, group.createdBy(), group.createdOn(),
                now);
        return repository.update(row, group.updatedOn(), rows)
                .flatMap(applied -> {
                    if (!applied) {
                        return lostTo(group);
                    }
                    indexer.index(doc).subscribe();
                    log.info("Question group updated: group={} program={} session={} questions={} by={}",
                            group.groupId(), group.programId(), group.sessionId(), rows.size(), user.userId());
                    return Mono.just(result(group.groupId(), group.programId(), group.sessionId(), group.batchId(),
                            now, questions));
                });
    }

    /**
     * #3a Partial update: only what is sent changes. Questions in updateQuestions keep their questionId and position,
     * addQuestions go at the end with new questionIds, removeQuestionIds are removed; title / description when given.
     * Same checks, in the same order, as #3 Update (ids and body → may change this interaction → exists (404), not
     * deleted (409 RTS_GROUP_DELETED), not launched (409 RTS_GROUP_LOCKED), unchanged since the caller's read (409
     * RTS_CONFLICT)), then: every questionId must be a current question of this interaction and 1 to
     * rtsapi.limits.max-questions questions must remain (400). Simultaneous saves: exactly one wins, as for #3.
     */
    public Mono<Map<String, Object>> patch(RequestUser user, String programId, String groupId,
            PatchGroupBody.Request request) {
        return Mono.fromCallable(() -> validator.validatePatch(programId, groupId, request))
                .flatMap(change -> findForChange(user, change.programId(), change.sessionId(), change.groupId())
                        .flatMap(group -> {
                            if (Constants.STATUS_DELETED.equals(group.status())) {
                                return Mono.error(deleted());
                            }
                            return requireNotLaunched(group).then(Mono.defer(() -> {
                                if (!change.expectedUpdatedOn().equals(group.updatedOn())) {
                                    log.debug("Patch: version mismatch: group={} sent={} stored={}",
                                            group.groupId(), change.expectedUpdatedOn(), group.updatedOn());
                                    return Mono.error(new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.CONFLICT,
                                            Constants.MSG_GROUP_CHANGED));
                                }
                                return repository.findCurrentQuestions(group)
                                        .flatMap(current -> applyPatch(user, group, change, current));
                            }));
                        }));
    }

    private Mono<Map<String, Object>> applyPatch(RequestUser user, StoredInteraction group, GroupPatch change,
            List<StoredQuestion> current) {
        java.util.Set<UUID> currentIds = new java.util.HashSet<>();
        current.forEach(q -> currentIds.add(q.questionId()));
        List<String> errors = new ArrayList<>();
        change.updates().keySet().stream().filter(id -> !currentIds.contains(id)).forEach(id -> errors.add(
                String.format(Constants.VAL_NOT_A_QUESTION, Constants.KEY_UPDATE_QUESTIONS, id)));
        change.removes().stream().filter(id -> !currentIds.contains(id)).forEach(id -> errors.add(
                String.format(Constants.VAL_NOT_A_QUESTION, Constants.KEY_REMOVE_QUESTION_IDS, id)));
        int remaining = current.size() - change.removes().size() + change.adds().size();
        if (errors.isEmpty() && (remaining < 1 || remaining > maxQuestions)) {
            errors.add(String.format(Constants.VAL_FINAL_QUESTIONS_COUNT, maxQuestions, remaining));
        }
        if (!errors.isEmpty()) {
            return Mono.error(RtsApiException.invalid(String.join(Constants.VAL_SEPARATOR, errors)));
        }
        Instant now = nextVersion(group.updatedOn());
        List<QuestionRow> edited = new ArrayList<>();
        List<UUID> kept = new ArrayList<>();
        List<Map<String, Object>> questions = new ArrayList<>();
        for (StoredQuestion q : current) {
            if (change.removes().contains(q.questionId())) {
                continue;
            }
            NewQuestion n = change.updates().get(q.questionId());
            if (n != null) {
                edited.add(new QuestionRow(q.questionId(), n.type().name(), n.mode(), body(n), n.maxChars()));
                questions.add(view(q.questionId(), n));
            } else {
                kept.add(q.questionId());
                questions.add(storedView(group, q));
            }
        }
        List<QuestionRow> added = new ArrayList<>();
        List<String> addedIds = new ArrayList<>();
        for (NewQuestion n : change.adds()) {
            UUID questionId = ids.questionId();
            added.add(new QuestionRow(questionId, n.type().name(), n.mode(), body(n), n.maxChars()));
            questions.add(view(questionId, n));
            addedIds.add(questionId.toString());
        }
        String title = change.title() != null ? change.title() : group.title();
        String description = change.descriptionGiven() ? change.description() : group.description();
        InteractionChange row = new InteractionChange(group.programId(), group.sessionId(), group.groupId(), title,
                description,
                user.userId(), now);
        GroupDocument doc = new GroupDocument(group.groupId(), group.programId(), group.sessionId(), group.batchId(),
                title, description, Constants.STATUS_ACTIVE, group.createdBy(), group.createdOn(), now);
        return repository.patch(row, group.updatedOn(), edited, kept, added)
                .flatMap(applied -> {
                    if (!applied) {
                        return lostTo(group);
                    }
                    indexer.index(doc).subscribe();
                    log.info("Question group patched: group={} program={} session={} edited={} added={} removed={} "
                            + "questions={} by={}", group.groupId(), group.programId(), group.sessionId(),
                            edited.size(), added.size(), change.removes().size(), questions.size(), user.userId());
                    Map<String, Object> result = result(group.groupId(), group.programId(), group.sessionId(),
                            group.batchId(), now, questions);
                    result.put(Constants.KEY_ADDED_QUESTION_IDS, addedIds);
                    return Mono.just(result);
                });
    }

    /**
     * Another change of the same interaction got to Cassandra first: 409 RTS_GROUP_DELETED if it was a delete, 409
     * RTS_GROUP_LOCKED if it was a launch, else 409 RTS_CONFLICT (reload and try again).
     */
    private Mono<Map<String, Object>> lostTo(StoredInteraction group) {
        return repository.findGroup(group.programId(), group.sessionId(), group.groupId())
                .map(StoredInteraction::status)
                .defaultIfEmpty(Constants.STATUS_DELETED)
                .flatMap(status -> {
                    log.info("Update: another change got there first: group={} read={} status now={}",
                            group.groupId(), group.updatedOn(), status);
                    if (Constants.STATUS_DELETED.equals(status)) {
                        return Mono.error(deleted());
                    }
                    return Mono.error(Constants.STATUS_LOCKED.equals(status) ? locked()
                            : new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.CONFLICT,
                                    Constants.MSG_GROUP_CHANGED));
                });
    }

    /**
     * #4 Delete (soft): status DELETED; questions and past results stay. Deleting an already deleted interaction
     * returns the same result (safe to retry), also when two deletes arrive at once (the row changes only while still
     * ACTIVE, decided in Redis). Checks: ids → Content Creator of the program → exists (404) → not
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
                            .flatMap(applied -> {
                                if (applied) {
                                    indexer.index(doc).subscribe();
                                    log.info("Question group deleted: group={} program={} session={} by={}",
                                            groupId, programId, sessionId, user.userId());
                                    return Mono.just(deletedResult(groupId));
                                }
                                // not ACTIVE any more: a simultaneous delete (same result) or a launch (locked)
                                return repository.findGroup(programId, sessionId, groupId)
                                        .map(StoredInteraction::status)
                                        .defaultIfEmpty(Constants.STATUS_DELETED)
                                        .flatMap(status -> {
                                            log.info("Delete: changed by a simultaneous request: group={} status={}",
                                                    groupId, status);
                                            return Constants.STATUS_LOCKED.equals(status)
                                                    ? Mono.<Map<String, Object>>error(locked())
                                                    : Mono.just(deletedResult(groupId));
                                        });
                            });
                });
    }

    /** #3 / #4: the interaction, if the caller may change it (see findAllowed). */
    private Mono<StoredInteraction> findForChange(RequestUser user, String programId, String sessionId,
            String groupId) {
        return findAllowed(user, programId, sessionId, groupId, true)
                .doOnNext(g -> log.debug("Change: interaction found: group={} status={} updatedOn={}", groupId,
                        g.status(), g.updatedOn()));
    }

    /**
     * Program access first (so nothing is revealed to others), then the interaction (404 if there is none), then the
     * rule for that interaction:
     * <ul>
     * <li>program-level (no batchId), created by a Content Creator of the program: read by its Content Creators and the
     * program's coordinators / trainers; changed only by its Content Creators (403 for coordinators).</li>
     * <li>program-level, created by a coordinator / trainer: read by the program's coordinators / trainers; changed by
     * its creator or a Program Coordinator of the program (AccessPolicy.requireProgramItemManager); 403 for Content
     * Creators.</li>
     * <li>batch (batchId): read by every coordinator / trainer of the program (as in the portal, other coordinators'
     * batches can be viewed); changed only by those with rights on that batch (AccessPolicy.requireBatchManager: 403,
     * or 409 RTS_BATCH_CLOSED once the batch has ended).</li>
     * </ul>
     * Called only after the ids are validated; defer: the program read is built when this step is reached.
     */
    /**
     * #2 Read's lookup. The caller is checked on programId first (Content Creator, or coordinator / trainer of it).
     * Then the interaction at programId / sessionId, with the per-interaction rules (allow); if it isn't there, one this
     * session links in its metadata (SourceResolver.linked; a session that doesn't link it still gets 404): from another
     * session of the same program (same rules), or from another program, readable by whoever may work on the session
     * that links it (the caller check already done).
     */
    private Mono<StoredInteraction> findReadable(RequestUser user, String programId, String sessionId, String batchId,
            String groupId) {
        return Mono.defer(() -> cachedPrograms.readProgram(programId, sessionId))
                .flatMap(program -> caller(user, programId, program)
                        .flatMap(caller -> repository.findGroup(programId, sessionId, groupId)
                                .switchIfEmpty(Mono.defer(() -> sources.linked(programId, program, sessionId, batchId,
                                        groupId)))
                                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_GROUP_NOT_FOUND)))
                                .flatMap(group -> programId.equals(group.programId())
                                        ? allow(user, caller, group, false).thenReturn(group)
                                        : Mono.just(group))));
    }

    private Mono<StoredInteraction> findAllowed(RequestUser user, String programId, String sessionId, String groupId,
            boolean change) {
        return Mono.defer(() -> programs.readProgram(programId))
                .flatMap(program -> caller(user, programId, program)
                        .flatMap(caller -> repository.findGroup(programId, sessionId, groupId)
                                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_GROUP_NOT_FOUND)))
                                .flatMap(group -> allow(user, caller, group, change).thenReturn(group))));
    }

    /**
     * Who the caller is in this program: a Content Creator (coordinators not read), else a coordinator / trainer of it
     * (read from cb-ext). Anyone else: 403, with the content creator message when the token has no coordinator role
     * (as before coordinators were supported).
     */
    private Mono<Caller> caller(RequestUser user, String programId, ProgramView program) {
        if (access.isContentCreator(user, program)) {
            log.debug("Access: content creator: program={} user={}", programId, user.userId());
            return Mono.just(new Caller(programId, program, true, null));
        }
        if (!access.hasCoordinatorRole(user)) {
            return Mono.error(RtsApiException.forbidden(Constants.MSG_CONTENT_CREATOR_ONLY));
        }
        return programMembers(user, programId).map(members -> new Caller(programId, program, false, members));
    }

    /**
     * The program's coordinators, when the caller is one of them; else 403. A token without a coordinator role is
     * refused before cb-ext is called.
     */
    private Mono<Map<String, String>> members(RequestUser user, String programId) {
        return access.hasCoordinatorRole(user) ? programMembers(user, programId)
                : Mono.error(RtsApiException.forbidden(Constants.MSG_COORDINATOR_ONLY));
    }

    /** The program's coordinators (userId -> role code) from cb-ext, checked: the caller must be one of them (403). */
    private Mono<Map<String, String>> programMembers(RequestUser user, String programId) {
        return coordinators.coordinators(programId, user.token())
                .flatMap(members -> checked(members, () -> {
                    String role = access.requireProgramMember(user, members);
                    log.debug("Access: program member: program={} user={} role={}", programId, user.userId(), role);
                }));
    }

    /**
     * A Content Creator's program-level interaction: no batchId and created by one of the program's creators. Other
     * program-level interactions were created by a coordinator / trainer (#1 without batchId).
     */
    private static boolean contentCreatorItem(ProgramView program, StoredInteraction group) {
        return group.batchId() == null && program.isCreator(group.createdBy());
    }

    /** The rule for one interaction (see findAllowed). */
    private Mono<Void> allow(RequestUser user, Caller caller, StoredInteraction group, boolean change) {
        Mono<Map<String, String>> members = caller.coordinators() != null ? Mono.just(caller.coordinators())
                : members(user, caller.programId());
        if (group.batchId() == null) {
            if (contentCreatorItem(caller.program(), group)) {
                if (change && !caller.contentCreator()) {
                    return Mono.error(RtsApiException.forbidden(Constants.MSG_CONTENT_CREATOR_ONLY));
                }
                return Mono.empty();
            }
            // a coordinator's / trainer's own program-level interaction: viewed by the program's members, changed by
            // its creator or a Program Coordinator; not by Content Creators
            return change ? members.flatMap(m -> checked(m,
                    () -> access.requireProgramItemManager(user, m, group.createdBy()))).then() : members.then();
        }
        // the batch must be in the program for a read too; viewing needs program membership only (as in the portal,
        // a coordinator sees other coordinators' batches), changing needs rights on the batch
        return members.flatMap(m -> batchFor(user, caller.programId(), caller.program(), m, group.batchId(), change))
                .then();
    }

    /**
     * The batch, in this program (404); with change, the caller must also have rights on it and it must still be
     * running (AccessPolicy.requireBatchManager: 403, 409 RTS_BATCH_CLOSED). The one batch check of every API.
     */
    private Mono<BatchView> batchFor(RequestUser user, String programId, ProgramView program,
            Map<String, String> members, String batchId, boolean change) {
        return batches.findBatch(programId, batchId)
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_BATCH_NOT_FOUND)))
                .flatMap(batch -> change ? checked(batch, () -> access.requireBatchManager(user, program, members,
                        batch)) : Mono.just(batch))
                .doOnNext(batch -> log.debug("Access: batch check passed: batch={} user={} change={}",
                        batch.batchId(), user.userId(), change));
    }

    /**
     * value, once the synchronous access check has passed; a refusal (RtsApiException) becomes this Mono's error, so
     * no operator throws.
     */
    private static <T> Mono<T> checked(T value, Runnable check) {
        return Mono.fromCallable(() -> {
            check.run();
            return value;
        });
    }

    /** The caller in one program: Content Creator, or a coordinator / trainer with their program's coordinators. */
    private record Caller(String programId, ProgramView program, boolean contentCreator,
            Map<String, String> coordinators) {
    }

    /**
     * #6 Search (library): ACTIVE interactions of the program, newest first, from Elasticsearch. Program access is
     * checked against the program (content read) before the index is queried, so another program's interactions
     * can't be listed by changing programId:
     * <ul>
     * <li>without filters.batchId: the program-level interactions ("Use existing" on both sides). Content Creators get
     * only those of the program's Content Creators; coordinators / trainers also get the program-level ones created by
     * coordinators / trainers.</li>
     * <li>filters.batchId: that batch's interactions, for the program's coordinators / trainers only (all of them may
     * view every batch's interactions; Content Creators may not).</li>
     * </ul>
     * filters.sessionId and filters.createdBy narrow the list; they reveal nothing more, as the caller may already list
     * it all. Without programId: the caller's own interactions in all programs (see searchOwn). Each item carries its
     * programId and batchId, as #5 Copy needs them. Errors: 400, 403, 404 program, 503 (content-service, cb-ext or
     * Elasticsearch unavailable).
     */
    public Mono<Map<String, Object>> search(RequestUser user, SearchGroupBody.Request request) {
        return Mono.fromCallable(() -> validator.validateSearch(request))
                .flatMap(q -> q.programId() == null ? searchOwn(user, q) : cachedPrograms.readProgram(q.programId())
                        .flatMap(program -> caller(user, q.programId(), program))
                        // a Content Creator asking for a batch's interactions must also be a coordinator of the program
                        .flatMap(caller -> q.batchId() == null || caller.coordinators() != null ? Mono.just(caller)
                                : members(user, q.programId()).thenReturn(caller))
                        .flatMap(caller -> {
                            log.debug("Search: program={} session={} batch={} createdBy={} page={} limit={} creator={}",
                                    q.programId(), q.sessionId(), q.batchId(), q.createdBy(), q.page(), q.limit(),
                                    caller.contentCreator());
                            // Content Creators list only their program's Content Creator interactions, not the
                            // coordinators' / trainers' own program-level ones
                            Set<String> createdByAny = q.batchId() == null && caller.contentCreator()
                                    ? caller.program().creators() : null;
                            return library.search(new QuestionGroupSearch.Query(q.programId(), q.sessionId(),
                                    q.batchId(), q.createdBy(), createdByAny, q.from(), q.limit()));
                        })
                        .map(page -> searchResult(page, q)));
    }

    /**
     * #6 without programId ("Use existing"): the caller's own ACTIVE program-level interactions in all programs.
     * createdBy always comes from the token; a filters.createdBy naming someone else is rejected (400), so no other
     * user's interactions can be listed. Needs a content creator or coordinator / trainer role only, as nothing beyond
     * the caller's own work is returned (for a coordinator / trainer: the program-level ones they created without a
     * batchId).
     */
    private Mono<Map<String, Object>> searchOwn(RequestUser user, GroupSearch q) {
        access.requireAuthorRole(user);
        if (q.createdBy() != null && !q.createdBy().equals(user.userId())) {
            return Mono.error(RtsApiException.invalid(String.format(Constants.VAL_CREATED_BY_SELF,
                    String.format(Constants.FIELD_CHILD, Constants.KEY_FILTERS, Constants.KEY_CREATED_BY))));
        }
        log.debug("Search: own interactions in all programs: user={} page={} limit={}", user.userId(), q.page(),
                q.limit());
        return library.search(new QuestionGroupSearch.Query(null, null, null, user.userId(), q.from(), q.limit()))
                .map(page -> searchResult(page, q));
    }

    private Map<String, Object> searchResult(QuestionGroupSearch.Page page, GroupSearch q) {
        List<Map<String, Object>> items = new ArrayList<>();
        for (QuestionGroupSearch.Hit h : page.items()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put(Constants.KEY_GROUP_ID, h.groupId());
            m.put(Constants.KEY_TITLE, h.title());
            m.put(Constants.KEY_PROGRAM_ID, h.programId());
            m.put(Constants.KEY_SESSION_ID, h.sessionId());
            m.put(Constants.KEY_BATCH_ID, h.batchId());
            m.put(Constants.KEY_CREATED_BY, h.createdBy());
            m.put(Constants.KEY_CREATED_ON, timestamps.format(h.createdOn()));
            m.put(Constants.KEY_LOCKED, Constants.STATUS_LOCKED.equals(h.status()));
            items.add(m);
        }
        log.debug("Search: program={} total={} returned={}", q.programId(), page.totalCount(), items.size());
        Map<String, Object> result = new LinkedHashMap<>();
        result.put(Constants.KEY_TOTAL_COUNT, page.totalCount());
        result.put(Constants.KEY_ITEMS, items);
        return result;
    }

    private Mono<Void> requireNotLaunched(StoredInteraction g) {
        if (Constants.STATUS_LOCKED.equals(g.status())) {
            return Mono.error(locked());
        }
        return repository.isLaunched(g.programId(), g.sessionId(), g.groupId())
                .doOnNext(launched -> log.debug("Launched check: group={} launched={}", g.groupId(), launched))
                .flatMap(launched -> launched
                        ? Mono.<Void>error(locked())
                        : Mono.<Void>empty());
    }

    private static RtsApiException locked() {
        return new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.GROUP_LOCKED, Constants.MSG_GROUP_LOCKED);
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

    /** The #5 copy result: the create result with sourceGroupId right after groupId (as in the contract). */
    private static Map<String, Object> withSource(Map<String, Object> result, String sourceGroupId) {
        Map<String, Object> m = new LinkedHashMap<>();
        result.forEach((k, v) -> {
            m.put(k, v);
            if (Constants.KEY_GROUP_ID.equals(k)) {
                m.put(Constants.KEY_SOURCE_GROUP_ID, sourceGroupId);
            }
        });
        return m;
    }

    private Map<String, Object> groupView(StoredInteraction g, List<Map<String, Object>> questions, boolean locked) {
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
    private Map<String, Object> storedView(StoredInteraction group, StoredQuestion q) {
        Map<String, Object> body = storedBody(group, q);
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

    /** A stored question's body JSON. Bad stored data is logged with its keys (not its content) and becomes a 500. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> storedBody(StoredInteraction group, StoredQuestion q) {
        try {
            return mapper.readValue(q.body(), Map.class);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            log.error("Stored question body could not be parsed: program={} group={} question={} error={}",
                    group.programId(), group.groupId(), q.questionId(), e.getClass().getSimpleName());
            throw RtsApiException.serverError(Constants.MSG_BODY_NOT_READ);
        }
    }

    /**
     * #5 Copy ("Use existing"): a new interaction with the source's title (or the given one), description and ACTIVE
     * questions; new groupId and questionIds, sourceGroupId = the source. The source is not changed, and it may be
     * launched (copying is how a launched interaction is reused). Two kinds:
     * <ul>
     * <li>no target.batchId (Content Creator): into a session of the same program, or of another program the caller is
     * a content creator of. The source must be program-level, and from another program the caller's own (else 404).
     * Then like #1 Create (session in the program 404, room 409 RTS_RESOURCE_LIMIT_REACHED).</li>
     * <li>target.batchId (Program Coordinator / trainer): within the same program only (400). The caller must manage
     * the target batch and it must be running (403, 404 batch, 409 RTS_BATCH_CLOSED), checked before the source is
     * looked at. Any interaction of the program may be the source (coordinators may view them all). Then like #1
     * Create for a batch (session 404, at most max-resources-per-batch-session 409 RTS_RESOURCE_LIMIT_REACHED).</li>
     * </ul>
     * Both: source not deleted (409 RTS_GROUP_DELETED), its questions still meet today's rules (400).
     */
    public Mono<Map<String, Object>> copy(RequestUser user, CopyGroupBody.Request request) {
        return Mono.fromCallable(() -> validator.validateCopy(request))
                .flatMap(copy -> {
                    if (copy.targetBatchId() != null) {
                        return copyToBatch(user, copy);
                    }
                    // the target program: the caller must be its Content Creator or a coordinator / trainer of it
                    return programs.readProgram(copy.targetProgramId(), copy.targetSessionId())
                            .flatMap(program -> caller(user, copy.targetProgramId(), program))
                            .flatMap(caller -> {
                                log.debug("Copy: program access passed: program={} user={} creator={} crossProgram={}",
                                        copy.targetProgramId(), user.userId(), caller.contentCreator(),
                                        copy.crossProgram());
                                return repository.findGroup(copy.programId(), copy.sessionId(), copy.groupId())
                                        .filter(source -> copy.crossProgram() ? ownProgramLevel(user, source)
                                                : programLevel(caller, source))
                                        .switchIfEmpty(Mono.error(() ->
                                                RtsApiException.notFound(Constants.MSG_GROUP_NOT_FOUND)))
                                        .flatMap(source -> copyFrom(user, copy, source, caller.program(), caller));
                            });
                });
    }

    /** #5 into a batch (see copy): batch access first, then the source in the same program. */
    private Mono<Map<String, Object>> copyToBatch(RequestUser user, GroupCopy copy) {
        return programs.readProgram(copy.targetProgramId(), copy.targetSessionId())
                .flatMap(program -> batchAccess(user, program, copy.targetProgramId(), copy.targetBatchId())
                        .then(Mono.defer(() -> repository.findGroup(copy.programId(), copy.sessionId(),
                                copy.groupId())))
                        .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_GROUP_NOT_FOUND)))
                        .flatMap(source -> copyFrom(user, copy, source, program, null)));
    }

    /**
     * Without a target batch only program-level interactions are copied; a Content Creator only those of the program's
     * Content Creators (they can't view the others). Anything else is reported as not found.
     */
    private static boolean programLevel(Caller caller, StoredInteraction source) {
        if (source.batchId() != null || (caller.contentCreator() && !contentCreatorItem(caller.program(), source))) {
            log.debug("Copy: not a program-level source for this caller: group={} creator={}", source.groupId(),
                    caller.contentCreator());
            return false;
        }
        return true;
    }

    /**
     * From another program only the caller's own program-level interactions can be copied (as #6 lists them without
     * programId). Anything else is reported as not found, so other creators' interactions are not revealed.
     */
    private static boolean ownProgramLevel(RequestUser user, StoredInteraction source) {
        boolean own = user.userId().equals(source.createdBy()) && source.batchId() == null;
        if (!own) {
            log.debug("Copy: source in another program is not the caller's own: group={} user={}", source.groupId(),
                    user.userId());
        }
        return own;
    }

    /** caller: the caller in the target program for a copy without a target batch; null for a copy to a batch. */
    private Mono<Map<String, Object>> copyFrom(RequestUser user, GroupCopy copy, StoredInteraction source,
            ProgramView program, Caller caller) {
        log.debug("Copy: source found: group={} status={}", source.groupId(), source.status());
        if (Constants.STATUS_DELETED.equals(source.status())) {
            return Mono.error(deleted());
        }
        return repository.findCurrentQuestions(source)
                .map(qs -> qs.stream().map(q -> copiedQuestion(source, q)).toList())
                .flatMap(questions -> {
                    NewGroup group = validator.validateCopySource(new CreateGroupBody.Request(copy.targetProgramId(),
                            copy.targetSessionId(), copy.targetBatchId(), copyTitle(copy, source), source.description(),
                            questions));
                    // batch access was checked before the source was read (copyToBatch)
                    return group.batchId() == null ? save(user, group, caller, source.groupId())
                            : writeForBatch(user, group, program, source.groupId());
                });
    }

    /** The given title, else "source title (Copy)", shortening the source title so the whole fits the title limit. */
    private String copyTitle(GroupCopy copy, StoredInteraction source) {
        if (copy.title() != null) {
            return copy.title();
        }
        String base = source.title() == null ? Constants.EMPTY : source.title().strip();
        int room = Math.max(0, maxTitleLength - Constants.COPY_TITLE_SUFFIX.length());
        if (base.length() > room) {
            base = base.substring(0, room).strip();
        }
        return base + Constants.COPY_TITLE_SUFFIX;
    }

    /** A stored question as a create-request question, so the copy goes through the same rules as #1 Create. */
    private CreateGroupBody.Question copiedQuestion(StoredInteraction source, StoredQuestion q) {
        Map<String, Object> body = storedBody(source, q);
        List<CreateGroupBody.Option> options = null;
        if (body.get(Constants.KEY_OPTIONS) instanceof List<?> list) {
            options = new ArrayList<>();
            for (Object o : list) {
                if (o instanceof Map<?, ?> om) {
                    options.add(new CreateGroupBody.Option(text(om.get(Constants.KEY_ID)),
                            text(om.get(Constants.KEY_TEXT)), text(om.get(Constants.KEY_IMAGE_URL))));
                }
            }
        }
        List<String> correct = null;
        if (body.get(Constants.KEY_CORRECT_OPTION_IDS) instanceof List<?> ids) {
            correct = new ArrayList<>();
            for (Object id : ids) {
                correct.add(text(id));
            }
        }
        return new CreateGroupBody.Question(q.type(), q.mode(), text(body.get(Constants.KEY_TEXT)),
                text(body.get(Constants.KEY_QUESTION_IMAGE_URL)), options, correct, q.maxChars());
    }

    private static String text(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    /**
     * Result fields as in the contract: groupId, programId, sessionId, batchId, questionCount, updatedOn and questions
     * (with their new questionIds, so the editor can send a partial update straight away).
     */
    public Mono<Map<String, Object>> create(RequestUser user, CreateGroupBody.Request request) {
        return Mono.fromCallable(() -> validator.validateCreate(request))
                .flatMap(group -> programs.readProgram(group.programId(), group.sessionId())
                        .flatMap(program -> group.batchId() == null
                                ? caller(user, group.programId(), program).flatMap(c -> save(user, group, c, null))
                                : saveForBatch(user, group, program)));
    }

    /**
     * A batch interaction (#1 with batchId): checks, in order: coordinator / trainer of the program (403) → batch in
     * the program (404) → may manage it and it is running (403, 409 RTS_BATCH_CLOSED) → offline session of the program
     * (404) → fewer than rtsapi.coordination.max-resources-per-batch-session ACTIVE interactions of this batch in the
     * session (409 RTS_RESOURCE_LIMIT_REACHED). The session's own sessionResources (Content Creator's) don't count.
     */
    private Mono<Map<String, Object>> saveForBatch(RequestUser user, NewGroup group, ProgramView program) {
        return batchAccess(user, program, group.programId(), group.batchId())
                .then(Mono.defer(() -> writeForBatch(user, group, program, null))); // a new interaction: no source
    }

    /** Coordinator / trainer of the program (403) → batch in the program (404) → may manage it, running (403, 409). */
    private Mono<Void> batchAccess(RequestUser user, ProgramView program, String programId, String batchId) {
        return members(user, programId)
                .flatMap(members -> batchFor(user, programId, program, members, batchId, true))
                .then();
    }

    /**
     * After batchAccess: session in the program (404), room in this batch's session (409), then the write.
     * sourceGroupId: the interaction this one was copied from (#5 copy to a batch), null for #1 Create.
     */
    private Mono<Map<String, Object>> writeForBatch(RequestUser user, NewGroup group, ProgramView program,
            String sourceGroupId) {
        if (program.findOfflineSession(group.sessionId()).isEmpty()) {
            return Mono.error(RtsApiException.notFound(Constants.MSG_SESSION_NOT_FOUND));
        }
        return repository.countActiveBatchGroups(group.programId(), group.sessionId(), group.batchId())
                .flatMap(count -> {
                    log.debug("Create: batch session count: program={} session={} batch={} count={}",
                            group.programId(), group.sessionId(), group.batchId(), count);
                    if (count >= maxResourcesPerBatchSession) {
                        return Mono.error(new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.RESOURCE_LIMIT_REACHED,
                                String.format(Constants.MSG_BATCH_SESSION_RESOURCE_LIMIT,
                                        maxResourcesPerBatchSession)));
                    }
                    return write(user, group, sourceGroupId);
                });
    }

    /**
     * A program-level interaction (#1 / #5 without batchId), for a caller already checked by caller(): offline session
     * of the program (404), then
     * <ul>
     * <li>Content Creator: fewer than rtsapi.limits.max-resources-per-session entries in the session's sessionResources
     * (409 RTS_RESOURCE_LIMIT_REACHED).</li>
     * <li>coordinator / trainer of the program: no further check (no limit). The portal records it in the batch's
     * sessionDetails_v2 resources itself.</li>
     * </ul>
     * sourceGroupId: the interaction this one was copied from (#5), null for #1 Create.
     */
    private Mono<Map<String, Object>> save(RequestUser user, NewGroup group, Caller caller, String sourceGroupId) {
        ProgramView.Session session = caller.program().findOfflineSession(group.sessionId())
                .orElseThrow(() -> RtsApiException.notFound(Constants.MSG_SESSION_NOT_FOUND));
        if (caller.contentCreator()) {
            if (session.resourceCount() >= maxResourcesPerSession) {
                throw new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.RESOURCE_LIMIT_REACHED,
                        String.format(Constants.MSG_SESSION_RESOURCE_LIMIT, maxResourcesPerSession));
            }
        }
        return write(user, group, sourceGroupId);
    }

    /** Writes the checked interaction and its questions, then indexes it (after the response). */
    private Mono<Map<String, Object>> write(RequestUser user, NewGroup group, String sourceGroupId) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        String groupId = ids.groupId();
        GroupRow row = new GroupRow(group.programId(), group.sessionId(), groupId, group.batchId(), group.title(),
                group.description(), sourceGroupId, Constants.STATUS_ACTIVE, user.userId(), now);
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
                    log.info("Question group created: group={} program={} session={} batch={} questions={} source={} "
                            + "by={}", groupId, group.programId(), group.sessionId(), group.batchId(), rows.size(),
                            sourceGroupId, user.userId());
                    Map<String, Object> result = result(groupId, group.programId(), group.sessionId(),
                            group.batchId(), now, questions);
                    return sourceGroupId == null ? result : withSource(result, sourceGroupId);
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
