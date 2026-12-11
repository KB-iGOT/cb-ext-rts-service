package com.igot.cb.rtsapi.validation;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.model.CopyGroupBody;
import com.igot.cb.rtsapi.model.CreateGroupBody;
import com.igot.cb.rtsapi.model.GroupCopy;
import com.igot.cb.rtsapi.model.GroupPatch;
import com.igot.cb.rtsapi.model.GroupSearch;
import com.igot.cb.rtsapi.model.GroupUpdate;
import com.igot.cb.rtsapi.model.NewGroup;
import com.igot.cb.rtsapi.model.NewGroup.NewQuestion;
import com.igot.cb.rtsapi.model.PatchGroupBody;
import com.igot.cb.rtsapi.model.QuestionType;
import com.igot.cb.rtsapi.model.SearchGroupBody;
import com.igot.cb.rtsapi.model.UpdateGroupBody;
import com.igot.cb.rtsapi.support.Timestamps;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/**
 * Field and cross-field rules of a question group (technical design, section 7 "Limits"). Collects every problem
 * (up to {@value #MAX_ERRORS}) into one RTS_INVALID_REQUEST message so the editor can show them together.
 */
@Component
public class QuestionGroupValidator {

    public static final String GRADED = Constants.MODE_GRADED;
    public static final String POLL = Constants.MODE_POLL;

    /** iGOT content ids (do_ followed by letters / digits); also keeps the value safe to use in a URL path. */
    public static final Pattern CONTENT_ID = Pattern.compile("do_[A-Za-z0-9]{1,40}");
    public static final Pattern OPTION_ID = Pattern.compile("[A-Za-z0-9_-]{1,20}");
    /** Course batch ids: letters, digits, - and _. */
    public static final Pattern BATCH_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    public static final Pattern USER_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final int MAX_ERRORS = 10;

    private final RtsApiSettings.Limits limits;
    private final RtsApiSettings.Images images;
    private final Timestamps timestamps;
    private final RtsApiSettings.Search search;

    public QuestionGroupValidator(RtsApiSettings settings) {
        this.limits = settings.limits();
        this.images = settings.images();
        this.timestamps = new Timestamps(settings.timestampFormat());
        this.search = settings.search();
    }

    public NewGroup validateCreate(CreateGroupBody.Request r) {
        Errors errors = new Errors();
        if (r == null) {
            throw RtsApiException.invalid(String.format(Constants.VAL_REQUIRED, Constants.FIELD_REQUEST));
        }
        String programId = contentId(errors, Constants.KEY_PROGRAM_ID, r.programId());
        String sessionId = contentId(errors, Constants.KEY_SESSION_ID, r.sessionId());
        String batchId = batchId(errors, r.batchId());
        String title = text(errors, Constants.KEY_TITLE, r.title(), limits.maxTitleLength(), true);
        String description = text(errors, Constants.KEY_DESCRIPTION, r.description(), limits.maxDescriptionLength(), false);
        List<NewQuestion> questions = questions(errors, r.questions());
        errors.throwIfAny();
        return new NewGroup(programId, sessionId, batchId, title, description, questions);
    }

    /**
     * #3 Update: ids from the path and body, updatedOn from the caller's last read, and the complete new question
     * list under the same rules as #1 Create.
     */
    public GroupUpdate validateUpdate(String programId, String groupId, UpdateGroupBody.Request r) {
        Errors errors = new Errors();
        if (r == null) {
            throw RtsApiException.invalid(String.format(Constants.VAL_REQUIRED, Constants.FIELD_REQUEST));
        }
        contentId(errors, Constants.KEY_PROGRAM_ID, programId);
        contentId(errors, Constants.KEY_GROUP_ID, groupId);
        String sessionId = contentId(errors, Constants.KEY_SESSION_ID, r.sessionId());
        Instant updatedOn = timestamp(errors, Constants.KEY_UPDATED_ON, r.updatedOn());
        String title = text(errors, Constants.KEY_TITLE, r.title(), limits.maxTitleLength(), true);
        String description = text(errors, Constants.KEY_DESCRIPTION, r.description(), limits.maxDescriptionLength(), false);
        List<NewQuestion> questions = questions(errors, r.questions());
        errors.throwIfAny();
        return new GroupUpdate(programId, sessionId, groupId, updatedOn, title, description, questions);
    }

    /**
     * #3a Partial update: ids from the path, sessionId and updatedOn from the body; title (left out = unchanged),
     * description (left out = unchanged, "" = cleared); updateQuestions (questionId + complete content, same rules as
     * create), addQuestions (same rules as create), removeQuestionIds. Each list at most rtsapi.limits.max-questions;
     * a questionId at most once across updateQuestions and removeQuestionIds; at least one change. Whether the ids
     * belong to this interaction, and the count after the change, are checked against the stored questions by the
     * service.
     */
    public GroupPatch validatePatch(String programId, String groupId, PatchGroupBody.Request r) {
        if (r == null) {
            throw RtsApiException.invalid(String.format(Constants.VAL_REQUIRED, Constants.FIELD_REQUEST));
        }
        Errors errors = new Errors();
        contentId(errors, Constants.KEY_PROGRAM_ID, programId);
        contentId(errors, Constants.KEY_GROUP_ID, groupId);
        String sessionId = contentId(errors, Constants.KEY_SESSION_ID, r.sessionId());
        Instant updatedOn = timestamp(errors, Constants.KEY_UPDATED_ON, r.updatedOn());
        String title = r.title() == null ? null
                : text(errors, Constants.KEY_TITLE, r.title(), limits.maxTitleLength(), true);
        boolean descriptionGiven = r.description() != null;
        String description = descriptionGiven
                ? text(errors, Constants.KEY_DESCRIPTION, r.description(), limits.maxDescriptionLength(), false)
                : null;
        Set<UUID> seen = new HashSet<>();
        Map<UUID, NewQuestion> updates = new LinkedHashMap<>();
        List<PatchGroupBody.UpdateQuestion> updateList = r.updateQuestions() == null ? List.of() : r.updateQuestions();
        if (listSize(errors, Constants.KEY_UPDATE_QUESTIONS, updateList)) {
            for (int i = 0; i < updateList.size(); i++) {
                String at = String.format(Constants.FIELD_INDEX, Constants.KEY_UPDATE_QUESTIONS, i);
                PatchGroupBody.UpdateQuestion u = updateList.get(i);
                if (u == null) {
                    errors.add(String.format(Constants.VAL_REQUIRED, at));
                    continue;
                }
                UUID id = questionId(errors, child(at, Constants.KEY_QUESTION_ID), u.questionId(), seen);
                NewQuestion q = question(errors, at, u.content());
                if (id != null && q != null) {
                    updates.put(id, q);
                }
            }
        }
        List<NewQuestion> adds = new ArrayList<>();
        List<CreateGroupBody.Question> addList = r.addQuestions() == null ? List.of() : r.addQuestions();
        if (listSize(errors, Constants.KEY_ADD_QUESTIONS, addList)) {
            for (int i = 0; i < addList.size(); i++) {
                NewQuestion q = question(errors, String.format(Constants.FIELD_INDEX, Constants.KEY_ADD_QUESTIONS, i),
                        addList.get(i));
                if (q != null) {
                    adds.add(q);
                }
            }
        }
        Set<UUID> removes = new LinkedHashSet<>();
        List<String> removeList = r.removeQuestionIds() == null ? List.of() : r.removeQuestionIds();
        if (listSize(errors, Constants.KEY_REMOVE_QUESTION_IDS, removeList)) {
            for (int i = 0; i < removeList.size(); i++) {
                UUID id = questionId(errors, String.format(Constants.FIELD_INDEX, Constants.KEY_REMOVE_QUESTION_IDS, i),
                        removeList.get(i), seen);
                if (id != null) {
                    removes.add(id);
                }
            }
        }
        if (r.title() == null && !descriptionGiven && updateList.isEmpty() && addList.isEmpty()
                && removeList.isEmpty()) {
            errors.add(Constants.VAL_NOTHING_TO_CHANGE);
        }
        errors.throwIfAny();
        return new GroupPatch(programId, sessionId, groupId, updatedOn, title, descriptionGiven, description,
                Collections.unmodifiableMap(updates), List.copyOf(adds), Collections.unmodifiableSet(removes));
    }

    /** A list of the partial update: at most rtsapi.limits.max-questions entries. False (error added) if longer. */
    private boolean listSize(Errors errors, String field, List<?> list) {
        if (list.size() > limits.maxQuestions()) {
            errors.add(String.format(Constants.VAL_LIST_SIZE, field, limits.maxQuestions()));
            return false;
        }
        return true;
    }

    /** A questionId (UUID, as returned by read), not given twice in the same request. */
    private static UUID questionId(Errors errors, String field, String value, Set<UUID> seen) {
        UUID id;
        try {
            id = value == null || value.length() != 36 ? null : UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            id = null;
        }
        if (id == null) {
            errors.add(String.format(Constants.VAL_QUESTION_ID, field));
            return null;
        }
        if (!seen.add(id)) {
            errors.add(String.format(Constants.VAL_DUPLICATE_QUESTION_ID, field));
            return null;
        }
        return id;
    }

    /**
     * #5 Copy: source ids (programId, sessionId, groupId) and target (a program, a session, an optional batchId)
     * must be ids; title is optional (same rule as create when given).
     */
    public GroupCopy validateCopy(CopyGroupBody.Request r) {
        if (r == null) {
            throw RtsApiException.invalid(String.format(Constants.VAL_REQUIRED, Constants.FIELD_REQUEST));
        }
        Errors errors = new Errors();
        String programId = contentId(errors, Constants.KEY_PROGRAM_ID, r.programId());
        String sessionId = contentId(errors, Constants.KEY_SESSION_ID, r.sessionId());
        String groupId = contentId(errors, Constants.KEY_GROUP_ID, r.groupId());
        String targetProgramId = null;
        String targetSessionId = null;
        String targetBatchId = null;
        if (r.target() == null) {
            errors.add(String.format(Constants.VAL_REQUIRED, Constants.KEY_TARGET));
        } else {
            // another program is allowed; who may copy into it (and from where) is checked by the service
            targetProgramId = contentId(errors, child(Constants.KEY_TARGET, Constants.KEY_PROGRAM_ID),
                    r.target().programId());
            targetSessionId = contentId(errors, child(Constants.KEY_TARGET, Constants.KEY_SESSION_ID),
                    r.target().sessionId());
            targetBatchId = batchId(errors, child(Constants.KEY_TARGET, Constants.KEY_BATCH_ID), r.target().batchId());
        }
        if (targetBatchId != null && programId != null && targetProgramId != null && !programId.equals(targetProgramId)) {
            // a batch interaction is copied only from the same program
            errors.add(String.format(Constants.VAL_BATCH_COPY_SAME_PROGRAM,
                    child(Constants.KEY_TARGET, Constants.KEY_PROGRAM_ID)));
        }
        String title = text(errors, Constants.KEY_TITLE, r.title(), limits.maxTitleLength(), false);
        errors.throwIfAny();
        return new GroupCopy(programId, sessionId, groupId, targetProgramId, targetSessionId, targetBatchId, title);
    }

    /**
     * #5 Copy: the copied interaction must still meet today's rules (limits or allowed image domains may have changed
     * since it was saved). Problems are reported as RTS_INVALID_REQUEST naming the source's fields.
     */
    public NewGroup validateCopySource(CreateGroupBody.Request copied) {
        try {
            return validateCreate(copied);
        } catch (RtsApiException e) {
            throw RtsApiException.invalid(String.format(Constants.MSG_COPY_SOURCE_INVALID, e.getMessage()));
        }
    }

    /** 1 to the maximum number of questions, each valid; the same rules for create and update. */
    private List<NewQuestion> questions(Errors errors, List<CreateGroupBody.Question> list) {
        List<NewQuestion> questions = new ArrayList<>();
        if (list == null || list.isEmpty() || list.size() > limits.maxQuestions()) {
            errors.add(String.format(Constants.VAL_QUESTIONS_COUNT, Constants.KEY_QUESTIONS, limits.maxQuestions()));
            return questions;
        }
        for (int i = 0; i < list.size(); i++) {
            NewQuestion q = question(errors, String.format(Constants.FIELD_INDEX, Constants.KEY_QUESTIONS, i), list.get(i));
            if (q != null) {
                questions.add(q);
            }
        }
        return List.copyOf(questions);
    }

    /** A time in rtsapi.timestamp-format (UTC), as returned in updatedOn by create / read / update. */
    private Instant timestamp(Errors errors, String field, String value) {
        if (value == null || value.isBlank()) {
            errors.add(String.format(Constants.VAL_REQUIRED, field));
            return null;
        }
        try {
            return timestamps.parse(value.strip());
        } catch (DateTimeParseException e) {
            errors.add(String.format(Constants.VAL_TIMESTAMP, field));
            return null;
        }
    }

    /**
     * Ids of one interaction (#2 Read, #3 Update, #4 Delete): all three must be content ids (do_...), so they are safe
     * to use as keys. sessionId is the query parameter; a missing one is reported by name.
     */
    public void validateGroupKey(String programId, String sessionId, String groupId) {
        Errors errors = new Errors();
        contentId(errors, Constants.KEY_PROGRAM_ID, programId);
        contentId(errors, Constants.KEY_SESSION_ID, sessionId);
        contentId(errors, Constants.KEY_GROUP_ID, groupId);
        errors.throwIfAny();
    }

    /** #2 Read: the three ids as validateGroupKey, and batchId a batch id when given (optional). */
    public void validateReadKey(String programId, String sessionId, String batchId, String groupId) {
        Errors errors = new Errors();
        contentId(errors, Constants.KEY_PROGRAM_ID, programId);
        contentId(errors, Constants.KEY_SESSION_ID, sessionId);
        contentId(errors, Constants.KEY_GROUP_ID, groupId);
        batchId(errors, batchId);
        errors.throwIfAny();
    }

    /**
     * Ids of one run of an interaction in a batch session (reports): programId, sessionId and rtsQuestionGroupId content
     * ids (do_...), batchId a batch id; all required, so they are safe to use as keys.
     */
    public void validateRunKey(String programId, String batchId, String sessionId, String groupId) {
        Errors errors = new Errors();
        contentId(errors, Constants.KEY_PROGRAM_ID, programId);
        if (batchId == null || batchId.isEmpty()) {
            errors.add(String.format(Constants.VAL_REQUIRED, Constants.KEY_BATCH_ID));
        } else {
            batchId(errors, batchId);
        }
        contentId(errors, Constants.KEY_SESSION_ID, sessionId);
        contentId(errors, Constants.KEY_GROUP_ID, groupId);
        errors.throwIfAny();
    }

    /**
     * #6 library search: programId a content id or left out (all programs); filters.createdBy a user id, filters.sessionId
     * a content id and filters.batchId a batch id (each optional; sessionId and batchId only with programId); page 0 or more; limit
     * 1-maxLimit (default defaultLimit); and (page + 1) x limit within the index's result window, so deep paging can't
     * load Elasticsearch.
     */
    public GroupSearch validateSearch(SearchGroupBody.Request r) {
        if (r == null) {
            throw RtsApiException.invalid(String.format(Constants.VAL_REQUIRED, Constants.FIELD_REQUEST));
        }
        Errors errors = new Errors();
        // left out = the caller's own interactions in all programs (the service sets createdBy from the token)
        String programId = r.programId() == null ? null : contentId(errors, Constants.KEY_PROGRAM_ID, r.programId());
        String createdBy = null;
        String sessionId = null;
        String batchId = null;
        if (r.filters() != null && r.filters().createdBy() != null) {
            createdBy = r.filters().createdBy().strip();
            if (!USER_ID.matcher(createdBy).matches()) {
                errors.add(String.format(Constants.VAL_CREATED_BY_FILTER,
                        String.format(Constants.FIELD_CHILD, Constants.KEY_FILTERS, Constants.KEY_CREATED_BY)));
            }
        }
        if (r.filters() != null) {
            String sessionField = child(Constants.KEY_FILTERS, Constants.KEY_SESSION_ID);
            String batchField = child(Constants.KEY_FILTERS, Constants.KEY_BATCH_ID);
            if (r.filters().sessionId() != null) {
                sessionId = contentId(errors, sessionField, r.filters().sessionId());
            }
            batchId = batchId(errors, batchField, r.filters().batchId());
            // a session or batch belongs to one program: without programId they mean nothing
            if (r.programId() == null && r.filters().sessionId() != null) {
                errors.add(String.format(Constants.VAL_NEEDS_PROGRAM_ID, sessionField));
            }
            if (r.programId() == null && batchId != null) {
                errors.add(String.format(Constants.VAL_NEEDS_PROGRAM_ID, batchField));
            }
        }
        int page = r.page() == null ? 0 : r.page();
        if (page < 0) {
            errors.add(String.format(Constants.VAL_MIN, Constants.KEY_PAGE, 0));
        }
        int limit = r.limit() == null ? search.defaultLimit() : r.limit();
        if (limit < 1 || limit > search.maxLimit()) {
            errors.add(String.format(Constants.VAL_RANGE, Constants.KEY_LIMIT, 1, search.maxLimit()));
        }
        if (errors.count() == 0 && ((long) page + 1) * limit > search.maxResultWindow()) {
            errors.add(String.format(Constants.VAL_PAGE_WINDOW, search.maxResultWindow()));
        }
        errors.throwIfAny();
        return new GroupSearch(programId, createdBy, sessionId, batchId, page, limit);
    }

    private NewQuestion question(Errors errors, String at, CreateGroupBody.Question q) {
        if (q == null) {
            errors.add(String.format(Constants.VAL_REQUIRED, at));
            return null;
        }
        QuestionType type = QuestionType.parse(q.type()).orElse(null);
        if (type == null) {
            errors.add(String.format(Constants.VAL_TYPE, child(at, Constants.KEY_TYPE)));
            return null;
        }
        int before = errors.count();
        String text = text(errors, child(at, Constants.KEY_TEXT), q.text(), limits.maxQuestionLength(), true);
        String imageUrl = imageUrl(errors, child(at, Constants.KEY_QUESTION_IMAGE_URL), q.questionImageUrl());
        NewQuestion result = type.isChoice() ? choice(errors, at, type, text, imageUrl, q)
                : freeText(errors, at, type, text, imageUrl, q);
        return errors.count() == before ? result : null;
    }

    private NewQuestion choice(Errors errors, String at, QuestionType type, String text, String imageUrl,
            CreateGroupBody.Question q) {
        if (!GRADED.equals(q.mode()) && !POLL.equals(q.mode())) {
            errors.add(String.format(Constants.VAL_MODE, child(at, Constants.KEY_MODE)));
        }
        if (q.maxChars() != null) {
            errors.add(String.format(Constants.VAL_FREE_TEXT_ONLY, child(at, Constants.KEY_MAX_CHARS)));
        }
        List<NewGroup.Option> options = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        Set<String> texts = new HashSet<>();
        if (q.options() == null || q.options().size() < limits.minOptions() || q.options().size() > limits.maxOptions()) {
            errors.add(String.format(Constants.VAL_OPTIONS_COUNT, child(at, Constants.KEY_OPTIONS), limits.minOptions(),
                    limits.maxOptions()));
        } else {
            for (int i = 0; i < q.options().size(); i++) {
                String oat = String.format(Constants.FIELD_INDEX, child(at, Constants.KEY_OPTIONS), i);
                CreateGroupBody.Option o = q.options().get(i);
                if (o == null) {
                    errors.add(String.format(Constants.VAL_REQUIRED, oat));
                    continue;
                }
                if (o.id() == null || !OPTION_ID.matcher(o.id()).matches()) {
                    errors.add(String.format(Constants.VAL_OPTION_ID, child(oat, Constants.KEY_ID)));
                } else if (!ids.add(o.id())) {
                    errors.add(String.format(Constants.VAL_DUPLICATE_OPTION_ID, child(oat, Constants.KEY_ID)));
                }
                String otext = text(errors, child(oat, Constants.KEY_TEXT), o.text(), limits.maxOptionLength(), true);
                if (otext != null && !texts.add(otext.toLowerCase(Locale.ROOT))) {
                    errors.add(String.format(Constants.VAL_DUPLICATE_OPTION_TEXT, child(oat, Constants.KEY_TEXT)));
                }
                options.add(new NewGroup.Option(o.id(), otext, imageUrl(errors, child(oat, Constants.KEY_IMAGE_URL), o.imageUrl())));
            }
        }
        List<String> correct = q.correctOptionIds() == null ? List.of() : q.correctOptionIds();
        if (GRADED.equals(q.mode())) {
            Set<String> unique = new LinkedHashSet<>(correct);
            if (correct.isEmpty() || unique.size() != correct.size() || !ids.containsAll(unique)) {
                errors.add(String.format(Constants.VAL_CORRECT_OPTION_IDS, child(at, Constants.KEY_CORRECT_OPTION_IDS)));
            } else if (type == QuestionType.SINGLE && correct.size() != 1) {
                errors.add(String.format(Constants.VAL_SINGLE_ONE_CORRECT, child(at, Constants.KEY_CORRECT_OPTION_IDS)));
            }
        } else if (POLL.equals(q.mode()) && !correct.isEmpty()) {
            errors.add(String.format(Constants.VAL_POLL_NO_CORRECT, child(at, Constants.KEY_CORRECT_OPTION_IDS)));
        }
        return new NewQuestion(type, q.mode(), text, imageUrl, List.copyOf(options),
                GRADED.equals(q.mode()) ? List.copyOf(correct) : List.of(), null);
    }

    private NewQuestion freeText(Errors errors, String at, QuestionType type, String text, String imageUrl,
            CreateGroupBody.Question q) {
        if (q.mode() != null) {
            errors.add(String.format(Constants.VAL_CHOICE_ONLY, child(at, Constants.KEY_MODE)));
        }
        if (q.options() != null && !q.options().isEmpty()) {
            errors.add(String.format(Constants.VAL_CHOICE_ONLY, child(at, Constants.KEY_OPTIONS)));
        }
        if (q.correctOptionIds() != null && !q.correctOptionIds().isEmpty()) {
            errors.add(String.format(Constants.VAL_GRADED_CHOICE_ONLY, child(at, Constants.KEY_CORRECT_OPTION_IDS)));
        }
        int max = limits.maxCharsByType().getOrDefault(type.name(), 0);
        Integer maxChars = q.maxChars() == null ? Integer.valueOf(max) : q.maxChars();
        if (maxChars < 1 || maxChars > max) {
            errors.add(String.format(Constants.VAL_MAX_CHARS_RANGE, child(at, Constants.KEY_MAX_CHARS), max, type.name()));
        }
        return new NewQuestion(type, null, text, imageUrl, List.of(), List.of(), maxChars);
    }

    /** Optional: null or empty means a Content Creator's interaction (no batch). */
    private static String batchId(Errors errors, String value) {
        return batchId(errors, Constants.KEY_BATCH_ID, value);
    }

    private static String batchId(Errors errors, String field, String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        if (!BATCH_ID.matcher(value).matches()) {
            errors.add(String.format(Constants.VAL_BATCH_ID, field));
            return null;
        }
        return value;
    }

    /**
     * Optional image URL from the existing upload: https, a host that is one of images.allowedDomains or a subdomain of
     * one, no user info, no whitespace / control characters, no ".." path segments and at most images.maxUrlLength
     * characters. Only checked as text: the server never fetches the URL. Returns null when missing or invalid.
     */
    private String imageUrl(Errors errors, String field, String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        if (value.length() > images.maxUrlLength()) {
            errors.add(String.format(Constants.VAL_AT_MOST, field, images.maxUrlLength()));
            return null;
        }
        boolean ok = value.chars().noneMatch(c -> Character.isWhitespace(c) || Character.isISOControl(c));
        if (ok) {
            try {
                URI uri = new URI(value);
                ok = Constants.HTTPS.equalsIgnoreCase(uri.getScheme()) && uri.getHost() != null && uri.getRawUserInfo() == null
                        && !hasParentSegment(uri.getRawPath()) && allowedHost(uri.getHost());
            } catch (URISyntaxException e) {
                ok = false;
            }
        }
        if (!ok) {
            errors.add(String.format(Constants.VAL_IMAGE_URL, field));
            return null;
        }
        return value;
    }

    /** True when the path has a ".." segment (e.g. /a/../b). */
    private static boolean hasParentSegment(String rawPath) {
        return rawPath != null && (Constants.PATH_SEPARATOR + rawPath + Constants.PATH_SEPARATOR)
                .contains(Constants.PARENT_PATH_SEGMENT);
    }

    /** Host equals an allowed domain or ends with "." + an allowed domain (no domains configured = nothing allowed). */
    private boolean allowedHost(String host) {
        String h = host.toLowerCase(Locale.ROOT);
        return images.allowedDomains().stream().anyMatch(d -> h.equals(d) || h.endsWith(Constants.DOT + d));
    }

    /** "parent.child" field path for messages. */
    private static String child(String parent, String name) {
        return String.format(Constants.FIELD_CHILD, parent, name);
    }

    private static String contentId(Errors errors, String field, String value) {
        if (value == null || !CONTENT_ID.matcher(value).matches()) {
            errors.add(String.format(Constants.VAL_CONTENT_ID, field));
            return null;
        }
        return value;
    }

    /** Trimmed text within maxLength; blank counts as missing. Returns null when missing or invalid. */
    private static String text(Errors errors, String field, String value, int maxLength, boolean required) {
        String t = value == null ? null : value.strip();
        if (t == null || t.isEmpty()) {
            if (required) {
                errors.add(String.format(Constants.VAL_REQUIRED, field));
            }
            return null;
        }
        if (t.length() > maxLength) {
            errors.add(String.format(Constants.VAL_AT_MOST, field, maxLength));
            return null;
        }
        if (t.chars().anyMatch(c -> Character.isISOControl(c) && c != '\n' && c != '\r' && c != '\t')) {
            errors.add(String.format(Constants.VAL_CONTROL_CHARACTERS, field));
            return null;
        }
        return t;
    }

    private static final class Errors {
        private final List<String> list = new ArrayList<>();

        void add(String message) {
            list.add(message);
        }

        int count() {
            return list.size();
        }

        void throwIfAny() {
            if (!list.isEmpty()) {
                throw RtsApiException.invalid(String.join(Constants.VAL_SEPARATOR, list.subList(0, Math.min(list.size(), MAX_ERRORS))));
            }
        }
    }
}
