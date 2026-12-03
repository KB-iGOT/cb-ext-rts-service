package com.igot.cb.rtsapi.auth;

import java.util.List;

/** The caller of a REST API, taken only from the verified token (never from the request body). */
public record RequestUser(String userId, String name, List<String> roles) {

    public boolean hasAnyRole(List<String> wanted) {
        return roles.stream().anyMatch(r -> wanted.stream().anyMatch(w -> w.trim().equalsIgnoreCase(r)));
    }
}
