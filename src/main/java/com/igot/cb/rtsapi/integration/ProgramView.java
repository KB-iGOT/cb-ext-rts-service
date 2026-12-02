package com.igot.cb.rtsapi.integration;

import com.igot.cb.rtsapi.common.Constants;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

/**
 * The parts of a program's hierarchy the RTS APIs need: status, owning channel, creators and the offline sessions.
 * Built from content-service's hierarchy read (result.content).
 */
public final class ProgramView {

    public static final String OFFLINE_SESSION = Constants.PRIMARY_CATEGORY_OFFLINE_SESSION;
    private static final int MAX_NODES = 20_000;

    /** An offline session node; resourceCount = entries in its sessionResources. */
    public record Session(String identifier, int resourceCount) {
    }

    private final String identifier;
    private final String status;
    private final String channel;
    private final Set<String> creators;
    private final JsonNode root;

    private ProgramView(String identifier, String status, String channel, Set<String> creators, JsonNode root) {
        this.identifier = identifier;
        this.status = status;
        this.channel = channel;
        this.creators = creators;
        this.root = root;
    }

    public static ProgramView of(JsonNode content, ObjectMapper mapper) {
        Set<String> creators = new HashSet<>();
        addText(creators, content.get(Constants.CONTENT_CREATED_BY));
        JsonNode ids = content.get(Constants.CONTENT_CREATOR_IDS);
        if (ids != null && ids.isArray()) {
            ids.forEach(n -> addText(creators, n));
        }
        // creatorContacts is stored as a JSON string ("[{\"id\":..}]"), sometimes as an array
        JsonNode contacts = content.get(Constants.CONTENT_CREATOR_CONTACTS);
        if (contacts != null && contacts.isTextual()) {
            try {
                contacts = mapper.readTree(contacts.asText());
            } catch (Exception e) {
                contacts = null;
            }
        }
        if (contacts != null && contacts.isArray()) {
            contacts.forEach(c -> addText(creators, c.get(Constants.CONTENT_KEY_ID)));
        }
        return new ProgramView(text(content.get(Constants.CONTENT_IDENTIFIER)), text(content.get(Constants.CONTENT_STATUS)),
                text(content.get(Constants.CONTENT_CHANNEL)), Set.copyOf(creators), content);
    }

    public String identifier() {
        return identifier;
    }

    public String channel() {
        return channel;
    }

    public boolean isRetired() {
        return Constants.CONTENT_STATUS_RETIRED.equalsIgnoreCase(status);
    }

    public boolean isCreator(String userId) {
        return userId != null && creators.contains(userId);
    }

    /** The node with this identifier anywhere under the program, if it is an Offline Session. */
    public Optional<Session> findOfflineSession(String sessionId) {
        Deque<JsonNode> todo = new ArrayDeque<>();
        todo.push(root);
        int seen = 0;
        while (!todo.isEmpty() && seen++ < MAX_NODES) {
            JsonNode node = todo.pop();
            if (node != root && sessionId.equals(text(node.get(Constants.CONTENT_IDENTIFIER)))) {
                if (!OFFLINE_SESSION.equalsIgnoreCase(text(node.get(Constants.CONTENT_PRIMARY_CATEGORY)))) {
                    return Optional.empty();
                }
                JsonNode resources = node.get(Constants.CONTENT_SESSION_RESOURCES);
                return Optional.of(new Session(sessionId, resources != null && resources.isArray() ? resources.size() : 0));
            }
            JsonNode children = node.get(Constants.CONTENT_CHILDREN);
            if (children != null && children.isArray()) {
                children.forEach(todo::push);
            }
        }
        return Optional.empty();
    }

    private static void addText(Set<String> out, JsonNode n) {
        String t = text(n);
        if (t != null) {
            out.add(t);
        }
    }

    private static String text(JsonNode n) {
        return n != null && n.isTextual() && !n.asText().isBlank() ? n.asText() : null;
    }
}
