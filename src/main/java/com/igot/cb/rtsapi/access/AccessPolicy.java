package com.igot.cb.rtsapi.access;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.auth.RequestUser;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.integration.ProgramView;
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
