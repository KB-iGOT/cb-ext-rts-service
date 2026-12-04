package com.igot.cb.rtsapi.access;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.ProgramView;
import com.igot.cb.rtsapi.repository.BatchRepository.BatchView;
import java.util.Map;
import java.util.Set;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

/**
 * Who may do what with RTS data. All role rules live here, so they are checked the same way in every API and are
 * never left to the UI.
 */
@Component
public class AccessPolicy {

    private final RtsApiSettings settings;

    public AccessPolicy(RtsApiSettings settings) {
        this.settings = settings;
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

    /** A coordinator role in the token (rtsapi.coordination.roles); says nothing about any program yet. */
    public boolean hasCoordinatorRole(RequestUser user) {
        return user.hasAnyRole(settings.coordination().roles());
    }

    /**
     * May manage this batch's interactions (create, and the checks under requireBatchManager): a program member (requireProgramMember) whose role covers the batch ("own" =
     * the batch was created by the caller, course_batch.createdby; being a co-trainer does not count).
     * <ul>
     * <li>Program Coordinator: the batches they created (as in the portal, a PC can't manage another PC's batch); also
     * every batch if the program's batchSettings gives PROGRAM_COORDINATOR MANAGE_ALL_BATCHES.</li>
     * <li>Trainer: the program's batchSettings for their type: MANAGE_OWN_BATCHES = batches they created,
     * MANAGE_ALL_BATCHES = every batch; a type that is not listed (or a program without batchSettings) gets nothing.</li>
     * </ul>
     * Viewing a batch's interactions needs program membership only (see QuestionGroupService). Errors: 403.
     */
    public void requireBatchRights(RequestUser user, ProgramView program, Map<String, String> coordinators,
            BatchView batch) {
        String role = requireProgramMember(user, coordinators);
        Set<String> activities = program.batchActivities(role);
        boolean creator = user.userId().equals(batch.createdBy());
        boolean ownAllowed = Constants.ROLE_PROGRAM_COORDINATOR.equals(role)
                || activities.contains(Constants.MANAGE_OWN_BATCHES);
        boolean all = activities.contains(Constants.MANAGE_ALL_BATCHES);
        if (!all && !(ownAllowed && creator)) {
            throw RtsApiException.forbidden(Constants.MSG_BATCH_MANAGER_ONLY);
        }
    }

    /**
     * May change this batch's interactions: requireBatchRights, and the batch still running (not completed).
     * Errors: 403, then 409 RTS_BATCH_CLOSED.
     */
    public void requireBatchManager(RequestUser user, ProgramView program, Map<String, String> coordinators,
            BatchView batch) {
        requireBatchRights(user, program, coordinators, batch);
        if (batch.closed()) {
            throw new RtsApiException(HttpStatus.CONFLICT, ErrorCodes.BATCH_CLOSED, Constants.MSG_BATCH_CLOSED);
        }
    }

    /**
     * A content creator role (token user_roles), without a program. Only for reads of the caller's own data, such as
     * #6 search of their own interactions in all their programs.
     */
    public void requireContentCreatorRole(RequestUser user) {
        if (!user.hasAnyRole(settings.contentCreatorRoles())) {
            throw RtsApiException.forbidden(Constants.MSG_CONTENT_CREATOR_ROLE_ONLY);
        }
    }
}
