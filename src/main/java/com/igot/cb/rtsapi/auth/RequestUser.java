package com.igot.cb.rtsapi.auth;

import java.util.List;

/**
 * The caller of a REST API, taken only from the verified token (never from the request body). token: the verified
 * token itself, only to call other iGOT services as this user (cb-ext program coordinators); never logged, so
 * toString leaves it out.
 */
public record RequestUser(String userId, String name, List<String> roles, String token) {

    public RequestUser(String userId, String name, List<String> roles) {
        this(userId, name, roles, null);
    }

    public boolean hasAnyRole(List<String> wanted) {
        return roles.stream().anyMatch(r -> wanted.stream().anyMatch(w -> w.trim().equalsIgnoreCase(r)));
    }

    @Override
    public String toString() {
        return "RequestUser[userId=" + userId + ", roles=" + roles + "]";
    }
}
