package com.igot.cb.rtsapi.service;

import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.integration.CachedProgramClient;
import org.springframework.beans.factory.annotation.Qualifier;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.integration.CoordinatorClient;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl;
import com.igot.cb.rtsapi.repository.RtsSessionRepositoryImpl.RtsSessionRecord;
import com.igot.cb.rtsapi.repository.RtsSessionStoreImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl;
import com.igot.cb.rtsapi.repository.QuestionGroupRepositoryImpl.StoredInteraction;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer.GroupDocument;
import com.igot.cb.rtsapi.support.IdGenerator;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * #14 validate, the Cassandra checks behind LAUNCH and JOIN (the pass itself is written by the WebSocket module).
 * <ul>
 * <li>LAUNCH (Program Coordinator, or trainer with rights on the batch): the group is LOCKED at its first launch in any
 * batch (no more update or delete), then the launch with a 6-digit code is claimed in Redis (SET NX, see
 * {@link RtsSessionStoreImpl}) and written to rts_session_link by the one caller that claimed it, on the session's day in the
 * batch only. Launching again returns the same launch from Redis; after it has ended: RTS_RUN_ENDED (200, no
 * pass).</li>
 * <li>JOIN: a coordinator / trainer with rights on the batch gets the launch's state and code (Deck or Stage View);
 * other coordinators / trainers of the program may only watch in Stage View (read only, no code); a learner must be
 * enrolled in the batch, the launch LIVE and the code right.</li>
 * </ul>
 * The group may be reused from another session of the same program: its row (rts_question_group) is found in the
 * program, and that session is recorded on the launch row as its source. The launch row is always under the session
 * it runs in.
 */
@Service
public class RtsSessionService {

    private static final Logger log = LoggerFactory.getLogger(RtsSessionService.class);

    /**
     * Who is asking and for what. role: COORDINATOR or PARTICIPANT. rtsCode: only for coordinators. title: the
     * interaction's.
     */
    public record Launched(String role, String liveStatus, Instant launchedOn, String rtsCode,
            Instant updatedOn,
            String title, String message) {

        public Launched(String role, String liveStatus, Instant launchedOn, String rtsCode, Instant updatedOn,
                String title) {
            this(role, liveStatus, launchedOn, rtsCode, updatedOn, title, null);
        }

        /**
         * Nothing to join or launch (RTS_RUN_ENDED, RTS_SESSION_NOT_STARTED, RTS_SESSION_EXPIRED): #14 answers 200 with
         * only liveStatus and message, and no pass.
         */
        static Launched closed(String role, String liveStatus, String message) {
            return new Launched(role, liveStatus, null, null, null, null, message);
        }

        public boolean isClosed() {
            return message != null;
        }
    }

    /** The batch session (where it runs) and the group of a LAUNCH / JOIN. */
    public record Target(String programId, String batchId, String sessionId, String groupId) {
    }

    private final ProgramClient programs;
    private final CoordinatorClient coordinators;
    private final BatchRepositoryImpl batches;
    private final QuestionGroupRepositoryImpl groups;
    private final RtsSessionRepositoryImpl rtsSessions;
    private final QuestionGroupIndexer indexer;
    private final AccessPolicy access;
    private final IdGenerator ids;
    /** The interaction of a run, also one linked from another program ("Use existing"). */
    private final SourceResolver sources;
    /** The session's day in the batch (launch on that day only) and today. */
    private final SessionSchedule schedule;
    /** Who launches and who ends, decided in Redis (no lightweight transaction in Cassandra). */
    private final RtsSessionStoreImpl rtsSessionStore;

    public RtsSessionService(@Qualifier(CachedProgramClient.BEAN) ProgramClient programs, CoordinatorClient coordinators, BatchRepositoryImpl batches,
            QuestionGroupRepositoryImpl groups, RtsSessionRepositoryImpl rtsSessions, QuestionGroupIndexer indexer,
            AccessPolicy access, IdGenerator ids, SourceResolver sources, SessionSchedule schedule,
            RtsSessionStoreImpl rtsSessionStore) {
        this.programs = programs;
        this.coordinators = coordinators;
        this.batches = batches;
        this.groups = groups;
        this.rtsSessions = rtsSessions;
        this.indexer = indexer;
        this.access = access;
        this.ids = ids;
        this.sources = sources;
        this.schedule = schedule;
        this.rtsSessionStore = rtsSessionStore;
    }

    /**
     * LAUNCH. Checks, in order: program (404) and the session in it (404) → coordinator / trainer of the program with
     * rights on the batch (403), batch found (404) and running today (409 RTS_BATCH_NOT_STARTED / RTS_BATCH_CLOSED) →
     * the run in Redis: already launched = that launch (ended: RTS_RUN_ENDED, 200); not yet = only on the session's
     * day in the batch (before it: RTS_SESSION_NOT_STARTED, after it: RTS_SESSION_EXPIRED, both 200; no day known =
     * any day) →
     * group found (404), not
     * deleted (409 RTS_GROUP_DELETED), and, if it is a batch interaction, of this batch and session (404). Then lock,
     * then claim the launch in Redis and write its row.
     */
    public Mono<Launched> launch(RequestUser user, Target t) {
        return Mono.defer(() -> programs.readProgram(t.programId(), t.sessionId()))
                .flatMap(program -> checked(program, () -> requireSessions(program, t)))
                .flatMap(program -> members(user, t.programId())
                        .flatMap(members -> batch(t)
                                .flatMap(batch -> checked(batch, () -> {
                                    access.requireBatchManager(user, program, members, batch);
                                    access.requireBatchRunning(batch);
                                }))))
                .flatMap(batch -> rtsSessionStore.find(t.programId(), t.sessionId(), t.batchId(), t.groupId())
                        .map(Optional::of)
                        .defaultIfEmpty(Optional.empty())
                        .flatMap(existing -> launchOrReport(user, t, batch, existing.orElse(null))))
                .switchIfEmpty(Mono.error(RtsApiException::tryAgain));
    }

    /**
     * Not launched yet: launch on the session's day only. Launched and ended: RTS_RUN_ENDED. Launched and running: that
     * launch.
     */
    private Mono<Launched> launchOrReport(RequestUser user, Target t, BatchView batch,
            RtsSessionRecord existing) {
        if (existing == null) {
            return onSessionDay(t, day -> launchNow(user, t, schedule.launchTtl(day, batch.endDate())));
        }
        if (Constants.LIVE_STATUS_ENDED.equals(existing.liveStatus())) {
            return ended(Constants.ROLE_COORDINATOR, t, existing);
        }
        return group(t).map(g -> coordinator(existing, g.updatedOn(), g.title()));
    }

    private Mono<Launched> launchNow(RequestUser user, Target t, Duration launchTtl) {
        return group(t)
                .flatMap(g -> lockOnce(g, true))
                .flatMap(group -> launchOnce(user, t, group, launchTtl));
    }

    /**
     * A first launch: on the session's day in the batch (or when no day is known); before it RTS_SESSION_NOT_STARTED,
     * after it RTS_SESSION_EXPIRED (200, no launch row, the group stays unlocked).
     */
    private Mono<Launched> onSessionDay(Target t, Function<Optional<LocalDate>,
            Mono<Launched>> launch) {
        return schedule.day(t.programId(), t.batchId(), t.sessionId()).flatMap(day -> {
            LocalDate today = schedule.today();
            if (day.isPresent() && today.isBefore(day.get())) {
                log.info("Launch before the session's day {}: program={} batch={} session={} group={}", day.get(),
                        t.programId(), t.batchId(), t.sessionId(), t.groupId());
                return Mono.just(Launched.closed(Constants.ROLE_COORDINATOR,
                        Constants.LIVE_STATUS_SESSION_NOT_STARTED,
                        message(Constants.MSG_SESSION_STARTS_ON, day.get())));
            }
            if (day.isPresent() && today.isAfter(day.get())) {
                log.info("Launch after the session's day {}: program={} batch={} session={} group={}", day.get(),
                        t.programId(), t.batchId(), t.sessionId(), t.groupId());
                return Mono.just(Launched.closed(Constants.ROLE_COORDINATOR,
                        Constants.LIVE_STATUS_SESSION_EXPIRED,
                        message(Constants.MSG_SESSION_EXPIRED_ON, day.get())));
            }
            return launch.apply(day);
        });
    }

    /**
     * The run has ended: RTS_RUN_ENDED (200) with the session's day in the batch, else the day it ended, else the
     * message without a day.
     */
    private Mono<Launched> ended(String role, Target t, RtsSessionRecord l) {
        return schedule.day(t.programId(), t.batchId(), t.sessionId())
                .map(day -> day.or(() -> Optional.ofNullable(l.endedOn())
                        .map(on -> LocalDate.ofInstant(on, Constants.BATCH_ZONE))))
                .map(day -> Launched.closed(role, Constants.LIVE_STATUS_RUN_ENDED, day
                        .map(d -> message(Constants.MSG_RUN_ENDED_ON, d))
                        .orElse(Constants.MSG_RUN_ENDED)));
    }

    private static String message(String template, LocalDate day) {
        return template.formatted(day.format(Constants.SESSION_DAY_FORMAT));
    }

    /**
     * JOIN. First, for everyone: batch found (404) and running today (409 RTS_BATCH_NOT_STARTED / RTS_BATCH_CLOSED).
     * A coordinator / trainer of the program: the group must be found, not deleted, and of this batch session if it is
     * a batch interaction (404 / 409); with rights on the batch (AccessPolicy.batchAccess MANAGER) the launch's state and code,
     * also before it is launched (Lobby); without them, Stage View only (403 on Deck) and no code. RTS_RUN_ENDED
     * (200, no pass) after it ended. Anyone else is a learner: enrolled in the batch (403 RTS_NOT_ENROLLED), launch
     * LIVE (409 RTS_SESSION_NOT_LIVE; ended: RTS_RUN_ENDED, 200), and the code right when one is sent (400
     * RTS_INVALID_CODE): the app sends it
     * from the QR, the web Join sends none; Stage View is for coordinators.
     */
    public Mono<Launched> join(RequestUser user, Target t, String rtsCode, boolean stage) {
        return join(user, t, rtsCode, stage, false);
    }

    /**
     * JOIN as above; asLearner: the caller asked to join as a learner (#14 joinAs PARTICIPANT), so the learner checks
     * apply even to a coordinator or trainer of the program (PROGRAM_COORDINATOR, BP_PROGRAM_TRAINER): enrolled in the
     * batch, they take part from the learner portal like any learner, whatever their rights on the batch.
     */
    public Mono<Launched> join(RequestUser user, Target t, String rtsCode, boolean stage, boolean asLearner) {
        Mono<Map<String, String>> members = !asLearner && access.hasCoordinatorRole(user)
                ? coordinators.coordinators(t.programId(), user.token()).defaultIfEmpty(Map.of())
                : Mono.just(Map.of());
        return members.flatMap(m -> batch(t)
                        .flatMap(batch -> checked(batch, () -> access.requireBatchRunning(batch)))
                        .flatMap(batch -> m.containsKey(user.userId())
                                ? coordinatorJoin(user, t, m, batch, stage)
                                : learnerJoin(user, t, rtsCode, stage)))
                .switchIfEmpty(Mono.error(RtsApiException::tryAgain));
    }

    /**
     * End of a run (from the WebSocket module): ENDED once, decided in Redis ({@link RtsSessionStoreImpl#end}); the caller that
     * ended it records who, when, why and how many joined in rts_session_link. Already ended (by another pod): false,
     * nothing written. No launch in Redis (expired or lost): the end is recorded in Cassandra anyway.
     */
    public Mono<Boolean> end(Target t, String endedBy, Instant endedOn, String endReason,
            Integer joinedCount) {
        return rtsSessionStore.end(t.programId(), t.sessionId(), t.batchId(), t.groupId(), endedBy, endedOn, endReason)
                .flatMap(result -> {
                    log.info("Launch end: program={} batch={} session={} group={} reason={} result={}",
                            t.programId(), t.batchId(), t.sessionId(), t.groupId(), endReason, result);
                    return result == RtsSessionStoreImpl.EndResult.ALREADY_ENDED
                            ? Mono.just(false)
                            : rtsSessions.endRtsSession(t.programId(), t.sessionId(), t.batchId(), t.groupId(),
                                    new RtsSessionRepositoryImpl.RunEnd(endedBy, endedOn, endReason, joinedCount))
                                    .thenReturn(true);
                });
    }

    /** The launch: in Redis first (just written there by LAUNCH), else in Cassandra (after the Redis key expired). */
    private Mono<RtsSessionRecord> findRtsSession(Target t) {
        return rtsSessionStore.find(t.programId(), t.sessionId(), t.batchId(), t.groupId())
                .switchIfEmpty(Mono.defer(() -> rtsSessions.findRtsSession(t.programId(), t.sessionId(), t.batchId(),
                        t.groupId())));
    }

    private static void requireSessions(ProgramView program, Target t) {
        if (program.findOfflineSession(t.sessionId()).isEmpty()) {
            throw RtsApiException.notFound(Constants.MSG_SESSION_NOT_FOUND);
        }
    }

    private Mono<Map<String, String>> members(RequestUser user, String programId) {
        if (!access.hasCoordinatorRole(user)) {
            return Mono.error(RtsApiException.forbidden(Constants.MSG_COORDINATOR_ONLY));
        }
        return coordinators.coordinators(programId, user.token()).defaultIfEmpty(Map.of());
    }

    private Mono<BatchView> batch(Target t) {
        return batches.findBatch(t.programId(), t.batchId())
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_BATCH_NOT_FOUND)));
    }

    /**
     * The group: in whichever session of the program holds it (reuse within the program), else one of another program
     * that this batch session links (SourceResolver). A batch interaction runs only in its own batch and session. The
     * launch row then records where the group lives as its source.
     */
    private Mono<StoredInteraction> group(Target t) {
        return sources.resolve(t.programId(), t.sessionId(), t.batchId(), t.groupId())
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_GROUP_NOT_FOUND)))
                .flatMap(g -> {
                    if (Constants.STATUS_DELETED.equals(g.status())) {
                        return Mono.error(deleted());
                    }
                    if (g.batchId() != null
                            && (!g.batchId().equals(t.batchId()) || !g.sessionId().equals(t.sessionId()))) {
                        return Mono.error(RtsApiException.notFound(Constants.MSG_GROUP_NOT_IN_BATCH));
                    }
                    return Mono.just(g);
                });
    }

    /**
     * ACTIVE → LOCKED once (decided in Redis at the version read, QuestionGroupChangeGuardImpl), before any launch row
     * exists: a delete that gets there first makes the launch fail (409), and one that comes later fails on the lock.
     * Already LOCKED (another batch launched it, or a retry) is fine. Edited meanwhile (still ACTIVE, newer version):
     * read again and lock that version, once (retry); edited again: 409 RTS_CONFLICT.
     */
    private Mono<StoredInteraction> lockOnce(StoredInteraction g, boolean retry) {
        if (Constants.STATUS_LOCKED.equals(g.status())) {
            return Mono.just(g);
        }
        return groups.lock(g.programId(), g.sessionId(), g.groupId(), g.updatedOn()).flatMap(applied -> {
            if (applied) {
                indexer.index(document(g, Constants.STATUS_LOCKED)).subscribe();
                log.info("Question group locked at first launch: group={} program={} session={}", g.groupId(),
                        g.programId(), g.sessionId());
                return Mono.just(g);
            }
            return groups.findGroup(g.programId(), g.sessionId(), g.groupId())
                    .switchIfEmpty(Mono.error(RtsSessionService::deleted))
                    .flatMap(now -> {
                        if (Constants.STATUS_LOCKED.equals(now.status())) {
                            return Mono.just(now);
                        }
                        if (Constants.STATUS_ACTIVE.equals(now.status())) {
                            log.info("Launch: group edited while locking, version {} -> {}: group={}", g.updatedOn(),
                                    now.updatedOn(), g.groupId());
                            return retry ? lockOnce(now, false) : Mono.error(editedMeanwhile());
                        }
                        return Mono.error(deleted());
                    });
        });
    }

    /**
     * One launch per group per batch session, decided in Redis (SET NX): the caller that gets true writes
     * rts_session_link (plain INSERT; if that fails the claim is taken back and the caller is asked to retry); any
     * other caller gets the first launch back from Redis, with its code. No Cassandra read and no lightweight
     * transaction.
     */
    private Mono<Launched> launchOnce(RequestUser user, Target t, StoredInteraction g,
            Duration launchTtl) {
        Instant now = Instant.now();
        RtsSessionRecord row = new RtsSessionRecord(t.programId(), t.sessionId(), t.batchId(), t.groupId(), g.programId(),
                g.sessionId(),
                ids.rtsCode(), Constants.LIVE_STATUS_LIVE, user.userId(), now, null, null);
        return rtsSessionStore.claim(row, launchTtl).flatMap(first -> {
            if (Boolean.TRUE.equals(first)) {
                return rtsSessions.insertRtsSession(row)
                        .onErrorResume(e -> rtsSessionStore.remove(t.programId(), t.sessionId(), t.batchId(), t.groupId())
                                .then(Mono.error(e)))
                        .then(Mono.fromSupplier(() -> {
                            log.info("Launched: program={} batch={} session={} group={} source session={} by={} "
                                    + "redis ttl={}", t.programId(), t.batchId(), t.sessionId(), t.groupId(),
                                    g.sessionId(), user.userId(), launchTtl);
                            return coordinator(row, g.updatedOn(), g.title());
                        }));
            }
            return rtsSessionStore.find(t.programId(), t.sessionId(), t.batchId(), t.groupId())
                    .switchIfEmpty(Mono.error(RtsApiException::tryAgain))
                    .flatMap(existing -> {
                        if (Constants.LIVE_STATUS_ENDED.equals(existing.liveStatus())) {
                            return ended(Constants.ROLE_COORDINATOR, t, existing);
                        }
                        log.debug("Launch: already launched: group={} batch={}", t.groupId(), t.batchId());
                        return Mono.just(coordinator(existing, g.updatedOn(), g.title()));
                    });
        });
    }

    /**
     * A member of the program: with rights on the batch, Deck or Stage View and the code; without, Stage View only and
     * no code (403 on Deck). The launch row, when there is one, gives the group by its full key (one row); before the
     * launch the group is looked up in the program and checked like LAUNCH does.
     */
    private Mono<Launched> coordinatorJoin(RequestUser user, Target t, Map<String,
            String> members, BatchView batch,
            boolean stage) {
        // the program (batchSettings) is read only for trainers; a Program Coordinator manages every batch
        Mono<AccessPolicy.BatchAccess> rights = access.needsProgram(user, members)
                ? programs.readProgram(t.programId()).map(p -> access.batchAccess(user, p, members, batch))
                : Mono.fromCallable(() -> access.batchAccess(user, null, members, batch));
        return rights.map(r -> r == AccessPolicy.BatchAccess.MANAGER)
                .flatMap(manager -> {
                    if (!manager && !stage) {
                        return Mono.error(RtsApiException.forbidden(Constants.MSG_STAGE_ONLY_WITHOUT_BATCH_RIGHTS));
                    }
                    return findRtsSession(t)
                            .flatMap(l -> Constants.LIVE_STATUS_ENDED.equals(l.liveStatus())
                                    ? ended(Constants.ROLE_COORDINATOR, t, l)
                                    : title(l, t).map(title -> coordinator(l, null, title, manager)))
                            .switchIfEmpty(Mono.defer(() -> group(t).map(g -> new Launched(
                                    Constants.ROLE_COORDINATOR,
                                    Constants.LIVE_STATUS_NOT_STARTED, null, null, null, nullToEmpty(g.title())))));
                });
    }

    private Mono<Launched> learnerJoin(RequestUser user, Target t, String rtsCode,
            boolean stage) {
        if (stage) {
            return Mono.error(RtsApiException.forbidden(Constants.MSG_STAGE_COORDINATORS_ONLY));
        }
        return batches.isEnrolled(user.userId(), t.programId(), t.batchId())
                .flatMap(enrolled -> enrolled
                        ? findRtsSession(t)
                                .switchIfEmpty(Mono.error(() -> new RtsApiException(HttpStatus.CONFLICT,
                                        ErrorCodes.SESSION_NOT_LIVE, Constants.MSG_NOT_LIVE)))
                        : Mono.error(new RtsApiException(HttpStatus.FORBIDDEN, ErrorCodes.NOT_ENROLLED,
                                Constants.MSG_NOT_ENROLLED)))
                .flatMap(l -> {
                    if (Constants.LIVE_STATUS_ENDED.equals(l.liveStatus())) {
                        return ended(Constants.ROLE_PARTICIPANT, t, l);
                    }
                    if (rtsCode != null && !rtsCode.equals(l.rtsCode())) {
                        return Mono.error(new RtsApiException(HttpStatus.BAD_REQUEST, ErrorCodes.INVALID_CODE,
                                Constants.MSG_INVALID_CODE));
                    }
                    return title(l, t).map(title -> new Launched(Constants.ROLE_PARTICIPANT, l.liveStatus(),
                            l.launchedOn(), null, null, title));
                });
    }

    /**
     * The interaction's title for the screen, by the group's full key recorded on the launch row (one row read on
     * every JOIN, not the program partition); rows without it fall back to the program lookup. "" when the row can't
     * be found (the launch row decides access).
     */
    private Mono<String> title(RtsSessionRecord l, Target t) {
        Mono<StoredInteraction> g = l.sourceProgramId() != null && l.sourceSessionId() != null
                ? groups.findGroup(l.sourceProgramId(), l.sourceSessionId(), t.groupId())
                : groups.findGroupInProgram(t.programId(), t.groupId());
        return g.mapNotNull(StoredInteraction::title).defaultIfEmpty("");
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    private static Launched coordinator(RtsSessionRecord l, Instant updatedOn, String title) {
        return coordinator(l, updatedOn, title, true);
    }

    /** withCode false: a member without rights on the batch (Stage View only) is not given the join code. */
    private static Launched coordinator(RtsSessionRecord l, Instant updatedOn, String title, boolean withCode) {
        return new Launched(Constants.ROLE_COORDINATOR, l.liveStatus(), l.launchedOn(),
                withCode ? l.rtsCode() : null,
                updatedOn, title);
    }

    private static GroupDocument document(StoredInteraction g, String status) {
        return new GroupDocument(g.groupId(), g.programId(), g.sessionId(), g.batchId(), g.title(), g.description(),
                status, g.createdBy(), g.createdOn(), g.updatedOn());
    }

    private static RtsApiException deleted() {
        return new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.GROUP_DELETED, Constants.MSG_GROUP_DELETED);
    }

    private static RtsApiException editedMeanwhile() {
        return new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.CONFLICT, Constants.MSG_EDITED_WHILE_LAUNCHING);
    }

    private static <T> Mono<T> checked(T value, Runnable check) {
        return Mono.fromCallable(() -> {
            check.run();
            return value;
        });
    }
}
