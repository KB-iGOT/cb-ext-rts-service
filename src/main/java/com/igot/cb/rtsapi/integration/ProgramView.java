package com.igot.cb.rtsapi.integration;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.support.SessionResources;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The parts of a program's hierarchy the RTS APIs need: status, owning channel, creators, the offline sessions and
 * batchSettings (what each trainer type may do with batches). Built from content-service's hierarchy read
 * (result.content).
 */
public final class ProgramView {

    public static final String OFFLINE_SESSION = Constants.PRIMARY_CATEGORY_OFFLINE_SESSION;
    private static final int MAX_NODES = 20_000;

    /** An offline session node; resourceCount = entries in its sessionResources. */
    public record Session(String identifier, int resourceCount) {
    }

    private final String identifier;
    /** The program's name (reports); null when content-service gave none. */
    private final String name;
    private final String status;
    private final String channel;
    private final Set<String> creators;
    /** coordinatorType (upper case) -> activities (upper case); null when the program has no batchSettings. */
    private final Map<String, Set<String>> batchSettings;
    private final JsonNode root;

    private ProgramView(String identifier, String name, String status, String channel, Set<String> creators,
            Map<String, Set<String>> batchSettings, JsonNode root) {
        this.identifier = identifier;
        this.name = name;
        this.status = status;
        this.channel = channel;
        this.creators = creators;
        this.batchSettings = batchSettings;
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
        return new ProgramView(text(content.get(Constants.CONTENT_IDENTIFIER)), text(content.get(Constants.CONTENT_NAME)),
                text(content.get(Constants.CONTENT_STATUS)),
                text(content.get(Constants.CONTENT_CHANNEL)), Set.copyOf(creators),
                batchSettings(content.get(Constants.CONTENT_BATCH_SETTINGS)), content);
    }

    /** batchSettings: [{coordinatorType, activities: [..]}]. Not an array = not set (null); entries without a type are skipped. */
    private static Map<String, Set<String>> batchSettings(JsonNode settings) {
        if (settings == null || !settings.isArray()) {
            return null;
        }
        Map<String, Set<String>> byType = new HashMap<>();
        for (JsonNode entry : settings) {
            String type = text(entry.get(Constants.CONTENT_COORDINATOR_TYPE));
            JsonNode activities = entry.get(Constants.CONTENT_ACTIVITIES);
            if (type == null || activities == null || !activities.isArray()) {
                continue;
            }
            Set<String> set = byType.computeIfAbsent(type.trim().toUpperCase(Locale.ROOT), k -> new HashSet<>());
            activities.forEach(a -> {
                String activity = text(a);
                if (activity != null) {
                    set.add(activity.trim().toUpperCase(Locale.ROOT));
                }
            });
        }
        Map<String, Set<String>> copy = new HashMap<>();
        byType.forEach((k, v) -> copy.put(k, Set.copyOf(v)));
        return Map.copyOf(copy);
    }

    /**
     * A small copy for caching: identity, creators and batchSettings as they are, and of the hierarchy only the offline
     * sessions (identifier, primaryCategory, sessionResources), so findOfflineSession answers the same. A program's full
     * hierarchy can be megabytes; this keeps a few KB.
     */
    public ProgramView compact() {
        ObjectNode compactRoot = JsonNodeFactory.instance.objectNode();
        ArrayNode sessions = compactRoot.putArray(Constants.CONTENT_CHILDREN);
        Deque<JsonNode> todo = new ArrayDeque<>();
        todo.push(root);
        int seen = 0;
        while (!todo.isEmpty() && seen++ < MAX_NODES) {
            JsonNode node = todo.pop();
            if (node != root && OFFLINE_SESSION.equalsIgnoreCase(text(node.get(Constants.CONTENT_PRIMARY_CATEGORY)))) {
                ObjectNode copy = sessions.addObject();
                copy.set(Constants.CONTENT_IDENTIFIER, node.get(Constants.CONTENT_IDENTIFIER));
                copy.set(Constants.CONTENT_PRIMARY_CATEGORY, node.get(Constants.CONTENT_PRIMARY_CATEGORY));
                JsonNode resources = node.get(Constants.CONTENT_SESSION_RESOURCES);
                if (resources != null) {
                    copy.set(Constants.CONTENT_SESSION_RESOURCES, resources);
                }
            }
            JsonNode children = node.get(Constants.CONTENT_CHILDREN);
            if (children != null && children.isArray()) {
                children.forEach(todo::push);
            }
        }
        return new ProgramView(identifier, name, status, channel, creators, batchSettings, compactRoot);
    }

    /** True when the program has batchSettings (even an empty list, which grants trainers nothing). */
    public boolean hasBatchSettings() {
        return batchSettings != null;
    }

    /** The batchSettings activities of a trainer type (e.g. NATIONAL_LEAD_TRAINER); empty when not listed. */
    public Set<String> batchActivities(String coordinatorType) {
        if (batchSettings == null || coordinatorType == null) {
            return Set.of();
        }
        return batchSettings.getOrDefault(coordinatorType.toUpperCase(Locale.ROOT), Set.of());
    }

    public String identifier() {
        return identifier;
    }

    /** The program's name, for reports; null when not known. */
    public String name() {
        return name;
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

    /** The program's creators (createdBy, creatorIDs, creatorContacts): the Content Creators' user ids. */
    public Set<String> creators() {
        return creators;
    }

    /**
     * The sessionResources entry for groupId in this offline session of the program, if there is one (the interaction was
     * added to the session, possibly linked from another session or program).
     */
    public Optional<SessionResources.Link> findSessionResource(String sessionId, String groupId) {
        return offlineSessionNode(sessionId)
                .flatMap(node -> SessionResources.find(node.get(Constants.CONTENT_SESSION_RESOURCES), groupId));
    }

    private Optional<JsonNode> offlineSessionNode(String sessionId) {
        Deque<JsonNode> todo = new ArrayDeque<>();
        todo.push(root);
        int seen = 0;
        while (!todo.isEmpty() && seen++ < MAX_NODES) {
            JsonNode node = todo.pop();
            if (node != root && sessionId.equals(text(node.get(Constants.CONTENT_IDENTIFIER)))) {
                return OFFLINE_SESSION.equalsIgnoreCase(text(node.get(Constants.CONTENT_PRIMARY_CATEGORY)))
                        ? Optional.of(node) : Optional.empty();
            }
            JsonNode children = node.get(Constants.CONTENT_CHILDREN);
            if (children != null && children.isArray()) {
                children.forEach(todo::push);
            }
        }
        return Optional.empty();
    }

    /** The node with this identifier anywhere under the program, if it is an Offline Session. */
    public Optional<Session> findOfflineSession(String sessionId) {
        return offlineSessionNode(sessionId).map(node -> {
            JsonNode resources = node.get(Constants.CONTENT_SESSION_RESOURCES);
            return new Session(sessionId, resources != null && resources.isArray() ? resources.size() : 0);
        });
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
