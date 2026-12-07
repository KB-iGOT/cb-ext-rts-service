package com.igot.cb.rtsapi.service;

import com.igot.cb.rtsapi.access.AccessPolicy;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.integration.CoordinatorClient;
import com.igot.cb.rtsapi.integration.ProgramClient;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepository;
import com.igot.cb.rtsapi.repository.BatchRepository.BatchView;
import com.igot.cb.rtsapi.repository.LaunchRepository;
import com.igot.cb.rtsapi.repository.LaunchRepository.Launch;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository;
import com.igot.cb.rtsapi.repository.QuestionGroupRepository.StoredGroup;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer;
import com.igot.cb.rtsapi.search.QuestionGroupIndexer.GroupDocument;
import com.igot.cb.rtsapi.support.IdGenerator;
import java.time.Instant;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * #14 validate, the Cassandra checks behind LAUNCH and JOIN (the pass itself is written by the WebSocket module).
 * <ul>
 * <li>LAUNCH (Program Coordinator, or trainer with rights on the batch): the group is LOCKED at its first launch in any
 * batch (no more update or delete), then one rts_session_link row is written for this batch session with a 6-digit
 * code (INSERT … IF NOT EXISTS). Launching again returns the same launch; after it has ended: 409.</li>
 * <li>JOIN: a coordinator / trainer of the program sees the launch's state (any time, read only); a learner must be
 * enrolled in the batch, the launch LIVE and the code right.</li>
 * </ul>
 * The group may be reused from another session of the same program: its row (rts_question_group) is found in the
 * program, and that session is recorded on the launch row as its source. The launch row is always under the session
 * it runs in.
 */
@Service
public class LaunchService {

    private static final Logger log = LoggerFactory.getLogger(LaunchService.class);

    /**
     * Who is asking and for what. role: COORDINATOR or PARTICIPANT. rtsCode: only for coordinators. title: the
     * interaction's.
     */
    public record Launched(String role, String liveStatus, Instant launchedOn, String rtsCode, Instant updatedOn,
            String title) {
    }

    /** The batch session (where it runs) and the group of a LAUNCH / JOIN. */
    public record Target(String programId, String batchId, String sessionId, String groupId) {
    }

    private final ProgramClient programs;
    private final CoordinatorClient coordinators;
    private final BatchRepository batches;
    private final QuestionGroupRepository groups;
    private final LaunchRepository launches;
    private final QuestionGroupIndexer indexer;
    private final AccessPolicy access;
    private final IdGenerator ids;

    public LaunchService(ProgramClient programs, CoordinatorClient coordinators, BatchRepository batches,
            QuestionGroupRepository groups, LaunchRepository launches, QuestionGroupIndexer indexer,
            AccessPolicy access, IdGenerator ids) {
        this.programs = programs;
        this.coordinators = coordinators;
        this.batches = batches;
        this.groups = groups;
        this.launches = launches;
        this.indexer = indexer;
        this.access = access;
        this.ids = ids;
    }

    /**
     * LAUNCH. Checks, in order: program (404) and the session in it (404) → coordinator / trainer of the program with
     * rights on the batch (403), batch found (404) and running today (409 RTS_BATCH_NOT_STARTED / RTS_BATCH_CLOSED) →
     * group found (404), not
     * deleted (409 RTS_GROUP_DELETED), and, if it is a batch interaction, of this batch and session (404). Then lock, then the
     * launch row.
     */
    public Mono<Launched> launch(RequestUser user, Target t) {
        return Mono.defer(() -> programs.readDraftHierarchy(t.programId()))
                .flatMap(program -> checked(program, () -> requireSessions(program, t)))
                .flatMap(program -> members(user, t.programId())
                        .flatMap(members -> batch(t)
                                .flatMap(batch -> checked(batch, () -> {
                                    access.requireBatchManager(user, program, members, batch);
                                    access.requireBatchRunning(batch);
                                }))))
                .then(Mono.defer(() -> group(t)))
                .flatMap(this::lockOnce)
                .flatMap(group -> launchOnce(user, t, group));
    }

    /**
     * JOIN. First, for everyone: batch found (404) and running today (409 RTS_BATCH_NOT_STARTED / RTS_BATCH_CLOSED).
     * A coordinator / trainer of the program: the launch's state, also before it is launched (Lobby); 409
     * RTS_RUN_ENDED after it ended. Anyone else is a learner: enrolled in the batch (403 RTS_NOT_ENROLLED), launch LIVE
     * (409 RTS_SESSION_NOT_LIVE / RTS_RUN_ENDED), code right (400 RTS_INVALID_CODE); Stage View is for coordinators.
     */
    public Mono<Launched> join(RequestUser user, Target t, String rtsCode, boolean stage) {
        Mono<Boolean> member = access.hasCoordinatorRole(user)
                ? coordinators.coordinators(t.programId(), user.token()).map(m -> m.containsKey(user.userId()))
                : Mono.just(false);
        return member.flatMap(isMember -> batch(t)
                .flatMap(batch -> checked(batch, () -> access.requireBatchRunning(batch)))
                .then(Mono.defer(() -> isMember
                ? coordinatorJoin(t)
                : learnerJoin(user, t, rtsCode, stage))));
    }

    /**
     * End of a run (from the WebSocket module): ENDED once, with who, when, why and how many joined. Already ended (by
     * another pod) or never launched: nothing changes.
     */
    public Mono<Boolean> end(Target t, String endedBy, Instant endedOn, String endReason, Integer joinedCount) {
        return launches.endLaunch(t.programId(), t.sessionId(), t.batchId(), t.groupId(), endedBy, endedOn, endReason,
                        joinedCount)
                .doOnNext(applied -> log.info("Launch end: program={} batch={} session={} group={} reason={} applied={}",
                        t.programId(), t.batchId(), t.sessionId(), t.groupId(), endReason, applied));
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
        return coordinators.coordinators(programId, user.token());
    }

    private Mono<BatchView> batch(Target t) {
        return batches.findBatch(t.programId(), t.batchId())
                .switchIfEmpty(Mono.error(() -> RtsApiException.notFound(Constants.MSG_BATCH_NOT_FOUND)));
    }

    /**
     * The group, in whichever session of the program holds it (reuse within the program). A batch interaction runs only
     * in its own batch and session.
     */
    private Mono<StoredGroup> group(Target t) {
        return groups.findGroupInProgram(t.programId(), t.groupId())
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
     * ACTIVE → LOCKED once (lightweight transaction), before any launch row exists: a delete that gets there first
     * makes the launch fail (409), and one that comes later fails on the lock. Already LOCKED (another batch launched
     * it, or a retry) is fine.
     */
    private Mono<StoredGroup> lockOnce(StoredGroup g) {
        if (Constants.STATUS_LOCKED.equals(g.status())) {
            return Mono.just(g);
        }
        return groups.lock(g.programId(), g.sessionId(), g.groupId()).flatMap(applied -> {
            if (applied) {
                indexer.index(document(g, Constants.STATUS_LOCKED)).subscribe();
                log.info("Question group locked at first launch: group={} program={} session={}", g.groupId(),
                        g.programId(), g.sessionId());
                return Mono.just(g);
            }
            return groups.findGroup(g.programId(), g.sessionId(), g.groupId())
                    .filter(now -> Constants.STATUS_LOCKED.equals(now.status()))
                    .switchIfEmpty(Mono.error(LaunchService::deleted));
        });
    }

    /** One launch row per group per batch session; a second LAUNCH gets the first one back. */
    private Mono<Launched> launchOnce(RequestUser user, Target t, StoredGroup g) {
        Instant now = Instant.now();
        Launch row = new Launch(t.programId(), t.sessionId(), t.batchId(), t.groupId(), g.programId(), g.sessionId(),
                ids.rtsCode(), Constants.LIVE_STATUS_LIVE, user.userId(), now, null, null);
        return launches.insertLaunch(row).flatMap(written -> {
            if (written) {
                log.info("Launched: program={} batch={} session={} group={} source session={} by={}", t.programId(),
                        t.batchId(), t.sessionId(), t.groupId(), g.sessionId(), user.userId());
                return Mono.just(coordinator(row, g.updatedOn(), g.title()));
            }
            return launches.findLaunch(t.programId(), t.sessionId(), t.batchId(), t.groupId())
                    .switchIfEmpty(Mono.error(RtsApiException::tryAgain))
                    .flatMap(existing -> {
                        if (Constants.LIVE_STATUS_ENDED.equals(existing.liveStatus())) {
                            return Mono.error(runEnded());
                        }
                        log.debug("Launch: already launched: group={} batch={}", t.groupId(), t.batchId());
                        return Mono.just(coordinator(existing, g.updatedOn(), g.title()));
                    });
        });
    }

    private Mono<Launched> coordinatorJoin(Target t) {
        return title(t).flatMap(title -> launches.findLaunch(t.programId(), t.sessionId(), t.batchId(), t.groupId())
                .flatMap(l -> Constants.LIVE_STATUS_ENDED.equals(l.liveStatus())
                        ? Mono.<Launched>error(runEnded())
                        : Mono.just(coordinator(l, null, title)))
                .defaultIfEmpty(new Launched(Constants.ROLE_COORDINATOR, Constants.LIVE_STATUS_NOT_STARTED, null, null,
                        null, title)));
    }

    private Mono<Launched> learnerJoin(RequestUser user, Target t, String rtsCode, boolean stage) {
        if (stage) {
            return Mono.error(RtsApiException.forbidden(Constants.MSG_STAGE_COORDINATORS_ONLY));
        }
        return batches.isEnrolled(user.userId(), t.programId(), t.batchId())
                .flatMap(enrolled -> enrolled
                        ? launches.findLaunch(t.programId(), t.sessionId(), t.batchId(), t.groupId())
                                .switchIfEmpty(Mono.error(() -> new RtsApiException(HttpStatus.CONFLICT,
                                        ErrorCodes.SESSION_NOT_LIVE, Constants.MSG_NOT_LIVE)))
                        : Mono.error(new RtsApiException(HttpStatus.FORBIDDEN, ErrorCodes.NOT_ENROLLED,
                                Constants.MSG_NOT_ENROLLED)))
                .flatMap(l -> {
                    if (Constants.LIVE_STATUS_ENDED.equals(l.liveStatus())) {
                        return Mono.error(runEnded());
                    }
                    if (l.rtsCode() == null || !l.rtsCode().equals(rtsCode)) {
                        return Mono.error(new RtsApiException(HttpStatus.BAD_REQUEST, ErrorCodes.INVALID_CODE,
                                Constants.MSG_INVALID_CODE));
                    }
                    return title(t).map(title -> new Launched(Constants.ROLE_PARTICIPANT, l.liveStatus(),
                            l.launchedOn(), null, null, title));
                });
    }

    /** The interaction's title for the screen; "" when its row can't be found (the launch row decides access). */
    private Mono<String> title(Target t) {
        return groups.findGroupInProgram(t.programId(), t.groupId())
                .mapNotNull(StoredGroup::title)
                .defaultIfEmpty("");
    }

    private static Launched coordinator(Launch l, Instant updatedOn, String title) {
        return new Launched(Constants.ROLE_COORDINATOR, l.liveStatus(), l.launchedOn(), l.rtsCode(), updatedOn,
                title);
    }

    private static GroupDocument document(StoredGroup g, String status) {
        return new GroupDocument(g.groupId(), g.programId(), g.sessionId(), g.batchId(), g.title(), g.description(),
                status, g.createdBy(), g.createdOn(), g.updatedOn());
    }

    private static RtsApiException deleted() {
        return new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.GROUP_DELETED, Constants.MSG_GROUP_DELETED);
    }

    private static RtsApiException runEnded() {
        return new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.RUN_ENDED, Constants.MSG_RUN_ENDED);
    }

    private static <T> Mono<T> checked(T value, Runnable check) {
        return Mono.fromCallable(() -> {
            check.run();
            return value;
        });
    }
}
