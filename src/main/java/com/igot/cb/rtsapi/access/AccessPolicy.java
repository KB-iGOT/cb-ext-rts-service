package com.igot.cb.rtsapi.access;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepositoryImpl.BatchView;
import java.time.Clock;
import java.time.LocalDate;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

/**
 * Who may do what with RTS data. All role rules live here, so they are checked the same way in every API and are
 * never left to the UI.
 */
@Component
public class AccessPolicy {

    private final RtsApiSettings settings;
    /** Today's date for the batch checks, in {@link Constants#BATCH_ZONE}. */
    private final Clock clock;

    @Autowired
    public AccessPolicy(RtsApiSettings settings) {
        this(settings, Clock.system(Constants.BATCH_ZONE));
    }

    /** With a fixed clock, for tests. */
    public AccessPolicy(RtsApiSettings settings, Clock clock) {
        this.settings = settings;
        this.clock = clock.withZone(Constants.BATCH_ZONE);
    }

    /**
     * Content Creator of the program: has a content creator role (token user_roles) and is one of the program's
     * creators (createdBy, creatorIDs or creatorContacts of the program).
     */
    public void requireContentCreator(RequestUser user, ProgramView program) {
        if (!user.hasAnyRole(settings.contentCreatorRoles()) || !program.isCreator(user.userId())) {
            throw RtsApiException.forbidden(Constants.MSG_CONTENT_CREATOR_ONLY);
        }
    }

    /** True when the caller is a Content Creator of the program (same rule as requireContentCreator). */
    public boolean isContentCreator(RequestUser user, ProgramView program) {
        return user.hasAnyRole(settings.contentCreatorRoles()) && program.isCreator(user.userId());
    }

    /**
     * Program Coordinator or trainer of the program: a coordinator role in the token (rtsapi.coordination.roles) and an
     * active row in cb-ext's program_coordinator for this program. Returns the caller's role code there
     * (PROGRAM_COORDINATOR or a trainer type such as NATIONAL_LEAD_TRAINER).
     */
    public String requireProgramMember(RequestUser user, Map<String, String> coordinators) {
        String role = user.hasAnyRole(settings.coordination().roles()) ? coordinators.get(user.userId()) : null;
        if (role == null) {
            throw RtsApiException.forbidden(Constants.MSG_COORDINATOR_ONLY);
        }
        return role;
    }

    /**
     * May change a coordinator's / trainer's program-level interaction (no batchId, created by someone who is not a
     * creator of the program): a program member (requireProgramMember) who created it, or any Program Coordinator of the
     * program. A trainer changes only their own. Errors: 403.
     */
    public void requireProgramItemManager(RequestUser user, Map<String, String> coordinators, String createdBy) {
        String role = requireProgramMember(user, coordinators);
        if (!user.userId().equals(createdBy) && !Constants.ROLE_PROGRAM_COORDINATOR.equals(role)) {
            throw RtsApiException.forbidden(Constants.MSG_PROGRAM_ITEM_OWNER_ONLY);
        }
    }

    /** A coordinator role in the token (rtsapi.coordination.roles); says nothing about any program yet. */
    public boolean hasCoordinatorRole(RequestUser user) {
        return user.hasAnyRole(settings.coordination().roles());
    }

    /** What the caller may do with one batch (see batchAccess). */
    public enum BatchAccess {
        /** May launch, control (Deck + join code) and change the batch's interactions. */
        MANAGER,
        /** A member of the program without rights on this batch: may view, and watch in Stage View only. */
        MEMBER,
        /** Not a coordinator / trainer of the program. */
        NONE
    }

    /**
     * The one rule for a batch, used by every API (create / change of batch interactions, LAUNCH, JOIN):
     * <ul>
     * <li>NONE: no coordinator role in the token, or not in the program's coordinators (cb-ext).</li>
     * <li>MANAGER: a Program Coordinator of the program (every batch; batchSettings do not apply to them), or a trainer
     * whose type the program's batchSettings allow: MANAGE_ALL_BATCHES = every batch, MANAGE_OWN_BATCHES = batches they
     * created or are a co-trainer of (course_batch.createdby / cotrainers).</li>
     * <li>MEMBER: any other member of the program (a trainer type not in batchSettings, or not their batch).</li>
     * </ul>
     * program is only read for trainers, so it may be null for a Program Coordinator (see needsProgram).
     */
    public BatchAccess batchAccess(RequestUser user, ProgramView program, Map<String, String> coordinators,
            BatchView batch) {
        String role = memberRole(user, coordinators);
        if (role == null) {
            return BatchAccess.NONE;
        }
        if (Constants.ROLE_PROGRAM_COORDINATOR.equals(role)) {
            return BatchAccess.MANAGER;
        }
        Set<String> activities = program == null ? Set.of() : program.batchActivities(role);
        boolean own = user.userId().equals(batch.createdBy()) || batch.coTrainers().contains(user.userId());
        return activities.contains(Constants.MANAGE_ALL_BATCHES)
                || (activities.contains(Constants.MANAGE_OWN_BATCHES) && own) ? BatchAccess.MANAGER : BatchAccess.MEMBER;
    }

    /**
     * Whether batchAccess needs the program (its batchSettings): only for trainers. A Program Coordinator, or someone
     * who is not a member, is decided without it, so no content-service read is needed for them.
     */
    public boolean needsProgram(RequestUser user, Map<String, String> coordinators) {
        String role = memberRole(user, coordinators);
        return role != null && !Constants.ROLE_PROGRAM_COORDINATOR.equals(role);
    }

    /** The caller's role code in the program (coordinator role in the token and in cb-ext's list), else null. */
    private String memberRole(RequestUser user, Map<String, String> coordinators) {
        return hasCoordinatorRole(user) ? coordinators.get(user.userId()) : null;
    }

    /**
     * May change or launch this batch's interactions: batchAccess MANAGER, and the batch's last day not passed
     * (interactions can be prepared before the batch starts). Errors: 403 (not a member / no rights on the batch), then
     * 409 RTS_BATCH_CLOSED.
     */
    public void requireBatchManager(RequestUser user, ProgramView program, Map<String, String> coordinators,
            BatchView batch) {
        switch (batchAccess(user, program, coordinators, batch)) {
            case NONE -> throw RtsApiException.forbidden(Constants.MSG_COORDINATOR_ONLY);
            case MEMBER -> throw RtsApiException.forbidden(Constants.MSG_BATCH_MANAGER_ONLY);
            case MANAGER -> requireNotEnded(batch);
        }
    }

    /**
     * The batch is running today: from its start day to its end day, both included. For a live interaction (launch,
     * join, QR). Errors: 409 RTS_BATCH_NOT_STARTED, 409 RTS_BATCH_CLOSED.
     */
    public void requireBatchRunning(BatchView batch) {
        if (batch.notStarted(LocalDate.now(clock))) {
            throw new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.BATCH_NOT_STARTED,
                    Constants.MSG_BATCH_NOT_STARTED);
        }
        requireNotEnded(batch);
    }

    private void requireNotEnded(BatchView batch) {
        if (batch.ended(LocalDate.now(clock))) {
            throw new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.BATCH_CLOSED, Constants.MSG_BATCH_CLOSED);
        }
    }

    /**
     * A content creator or coordinator / trainer role (token user_roles), without a program. Only for reads of the
     * caller's own data: #6 search of their own interactions in all their programs. Errors: 403.
     */
    public void requireAuthorRole(RequestUser user) {
        if (!user.hasAnyRole(settings.contentCreatorRoles()) && !hasCoordinatorRole(user)) {
            throw RtsApiException.forbidden(Constants.MSG_AUTHOR_ROLE_ONLY);
        }
    }

    /**
     * A content creator role (token user_roles), without a program. Only for reads of the caller's own data.
     */
    public void requireContentCreatorRole(RequestUser user) {
        if (!user.hasAnyRole(settings.contentCreatorRoles())) {
            throw RtsApiException.forbidden(Constants.MSG_CONTENT_CREATOR_ROLE_ONLY);
        }
    }
}
