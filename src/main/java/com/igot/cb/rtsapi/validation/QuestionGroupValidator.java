package com.igot.cb.rtsapi.validation;

import static com.igot.cb.rtsapi.common.Constants.*;

import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.model.CreateGroupBody;
import com.igot.cb.rtsapi.model.NewGroup;
import com.igot.cb.rtsapi.model.NewGroup.NewQuestion;
import com.igot.cb.rtsapi.model.QuestionType;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/**
 * Field and cross-field rules of a question group (technical design, section 7 "Limits"). Collects every problem
 * (up to {@value #MAX_ERRORS}) into one RTS_INVALID_REQUEST message so the editor can show them together.
 */
@Component
public class QuestionGroupValidator {

    public static final String GRADED = MODE_GRADED;
    public static final String POLL = MODE_POLL;

    /** iGOT content ids (do_ followed by letters / digits); also keeps the value safe to use in a URL path. */
    public static final Pattern CONTENT_ID = Pattern.compile("do_[A-Za-z0-9]{1,40}");
    private static final Pattern OPTION_ID = Pattern.compile("[A-Za-z0-9_-]{1,20}");
    /** Course batch ids: letters, digits, - and _. */
    public static final Pattern BATCH_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final int MAX_ERRORS = 10;

    private final RtsApiSettings.Limits limits;
    private final RtsApiSettings.Images images;

    public QuestionGroupValidator(RtsApiSettings settings) {
        this.limits = settings.limits();
        this.images = settings.images();
    }

    public NewGroup validateCreate(CreateGroupBody.Request r) {
        Errors errors = new Errors();
        if (r == null) {
            throw RtsApiException.invalid(String.format(VAL_REQUIRED, FIELD_REQUEST));
        }
        String programId = contentId(errors, KEY_PROGRAM_ID, r.programId());
        String sessionId = contentId(errors, KEY_SESSION_ID, r.sessionId());
        String batchId = batchId(errors, r.batchId());
        String title = text(errors, KEY_TITLE, r.title(), limits.maxTitleLength(), true);
        String description = text(errors, KEY_DESCRIPTION, r.description(), limits.maxDescriptionLength(), false);
        List<NewQuestion> questions = new ArrayList<>();
        if (r.questions() == null || r.questions().isEmpty() || r.questions().size() > limits.maxQuestions()) {
            errors.add(String.format(VAL_QUESTIONS_COUNT, KEY_QUESTIONS, limits.maxQuestions()));
        } else {
            for (int i = 0; i < r.questions().size(); i++) {
                NewQuestion q = question(errors, String.format(FIELD_INDEX, KEY_QUESTIONS, i), r.questions().get(i));
                if (q != null) {
                    questions.add(q);
                }
            }
        }
        errors.throwIfAny();
        return new NewGroup(programId, sessionId, batchId, title, description, List.copyOf(questions));
    }

    private NewQuestion question(Errors errors, String at, CreateGroupBody.Question q) {
        if (q == null) {
            errors.add(String.format(VAL_REQUIRED, at));
            return null;
        }
        QuestionType type = QuestionType.parse(q.type()).orElse(null);
        if (type == null) {
            errors.add(String.format(VAL_TYPE, child(at, KEY_TYPE)));
            return null;
        }
        int before = errors.count();
        String text = text(errors, child(at, KEY_TEXT), q.text(), limits.maxQuestionLength(), true);
        String imageUrl = imageUrl(errors, child(at, KEY_QUESTION_IMAGE_URL), q.questionImageUrl());
        NewQuestion result = type.isChoice() ? choice(errors, at, type, text, imageUrl, q)
                : freeText(errors, at, type, text, imageUrl, q);
        return errors.count() == before ? result : null;
    }

    private NewQuestion choice(Errors errors, String at, QuestionType type, String text, String imageUrl,
            CreateGroupBody.Question q) {
        if (!GRADED.equals(q.mode()) && !POLL.equals(q.mode())) {
            errors.add(String.format(VAL_MODE, child(at, KEY_MODE)));
        }
        if (q.maxChars() != null) {
            errors.add(String.format(VAL_FREE_TEXT_ONLY, child(at, KEY_MAX_CHARS)));
        }
        List<NewGroup.Option> options = new ArrayList<>();
        Set<String> ids = new HashSet<>();
        Set<String> texts = new HashSet<>();
        if (q.options() == null || q.options().size() < limits.minOptions() || q.options().size() > limits.maxOptions()) {
            errors.add(String.format(VAL_OPTIONS_COUNT, child(at, KEY_OPTIONS), limits.minOptions(),
                    limits.maxOptions()));
        } else {
            for (int i = 0; i < q.options().size(); i++) {
                String oat = String.format(FIELD_INDEX, child(at, KEY_OPTIONS), i);
                CreateGroupBody.Option o = q.options().get(i);
                if (o == null) {
                    errors.add(String.format(VAL_REQUIRED, oat));
                    continue;
                }
                if (o.id() == null || !OPTION_ID.matcher(o.id()).matches()) {
                    errors.add(String.format(VAL_OPTION_ID, child(oat, KEY_ID)));
                } else if (!ids.add(o.id())) {
                    errors.add(String.format(VAL_DUPLICATE_OPTION_ID, child(oat, KEY_ID)));
                }
                String otext = text(errors, child(oat, KEY_TEXT), o.text(), limits.maxOptionLength(), true);
                if (otext != null && !texts.add(otext.toLowerCase(Locale.ROOT))) {
                    errors.add(String.format(VAL_DUPLICATE_OPTION_TEXT, child(oat, KEY_TEXT)));
                }
                options.add(new NewGroup.Option(o.id(), otext, imageUrl(errors, child(oat, KEY_IMAGE_URL), o.imageUrl())));
            }
        }
        List<String> correct = q.correctOptionIds() == null ? List.of() : q.correctOptionIds();
        if (GRADED.equals(q.mode())) {
            Set<String> unique = new LinkedHashSet<>(correct);
            if (correct.isEmpty() || unique.size() != correct.size() || !ids.containsAll(unique)) {
                errors.add(String.format(VAL_CORRECT_OPTION_IDS, child(at, KEY_CORRECT_OPTION_IDS)));
            } else if (type == QuestionType.SINGLE && correct.size() != 1) {
                errors.add(String.format(VAL_SINGLE_ONE_CORRECT, child(at, KEY_CORRECT_OPTION_IDS)));
            }
        } else if (POLL.equals(q.mode()) && !correct.isEmpty()) {
            errors.add(String.format(VAL_POLL_NO_CORRECT, child(at, KEY_CORRECT_OPTION_IDS)));
        }
        return new NewQuestion(type, q.mode(), text, imageUrl, List.copyOf(options),
                GRADED.equals(q.mode()) ? List.copyOf(correct) : List.of(), null);
    }

    private NewQuestion freeText(Errors errors, String at, QuestionType type, String text, String imageUrl,
            CreateGroupBody.Question q) {
        if (q.mode() != null) {
            errors.add(String.format(VAL_CHOICE_ONLY, child(at, KEY_MODE)));
        }
        if (q.options() != null && !q.options().isEmpty()) {
            errors.add(String.format(VAL_CHOICE_ONLY, child(at, KEY_OPTIONS)));
        }
        if (q.correctOptionIds() != null && !q.correctOptionIds().isEmpty()) {
            errors.add(String.format(VAL_GRADED_CHOICE_ONLY, child(at, KEY_CORRECT_OPTION_IDS)));
        }
        int max = limits.maxCharsByType().getOrDefault(type.name(), 0);
        Integer maxChars = q.maxChars() == null ? Integer.valueOf(max) : q.maxChars();
        if (maxChars < 1 || maxChars > max) {
            errors.add(String.format(VAL_MAX_CHARS_RANGE, child(at, KEY_MAX_CHARS), max, type.name()));
        }
        return new NewQuestion(type, null, text, imageUrl, List.of(), List.of(), maxChars);
    }

    /** Optional: null or empty means a Content Creator's interaction (no batch). */
    private static String batchId(Errors errors, String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        if (!BATCH_ID.matcher(value).matches()) {
            errors.add(String.format(VAL_BATCH_ID, KEY_BATCH_ID));
            return null;
        }
        return value;
    }

    /**
     * Optional image URL from the existing S3 upload: https, a host, no user info, no whitespace / control characters,
     * no ".." path segments, at most images.maxUrlLength characters and, when prefixes are configured, starting with
     * one of them. Only checked as text: the server never fetches the URL. Returns null when missing or invalid.
     */
    private String imageUrl(Errors errors, String field, String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        if (value.length() > images.maxUrlLength()) {
            errors.add(String.format(VAL_AT_MOST, field, images.maxUrlLength()));
            return null;
        }
        boolean ok = value.chars().noneMatch(c -> Character.isWhitespace(c) || Character.isISOControl(c));
        if (ok) {
            try {
                URI uri = new URI(value);
                ok = HTTPS.equalsIgnoreCase(uri.getScheme()) && uri.getHost() != null && uri.getRawUserInfo() == null
                        && (uri.getRawPath() == null || !(PATH_SEPARATOR + uri.getRawPath() + PATH_SEPARATOR).contains(PARENT_PATH_SEGMENT));
            } catch (URISyntaxException e) {
                ok = false;
            }
        }
        if (ok && !images.allowedUrlPrefixes().isEmpty()) {
            ok = images.allowedUrlPrefixes().stream().anyMatch(value::startsWith);
        }
        if (!ok) {
            errors.add(String.format(VAL_IMAGE_URL, field));
            return null;
        }
        return value;
    }

    /** "parent.child" field path for messages. */
    private static String child(String parent, String name) {
        return String.format(FIELD_CHILD, parent, name);
    }

    private static String contentId(Errors errors, String field, String value) {
        if (value == null || !CONTENT_ID.matcher(value).matches()) {
            errors.add(String.format(VAL_CONTENT_ID, field));
            return null;
        }
        return value;
    }

    /** Trimmed text within maxLength; blank counts as missing. Returns null when missing or invalid. */
    private static String text(Errors errors, String field, String value, int maxLength, boolean required) {
        String t = value == null ? null : value.strip();
        if (t == null || t.isEmpty()) {
            if (required) {
                errors.add(String.format(VAL_REQUIRED, field));
            }
            return null;
        }
        if (t.length() > maxLength) {
            errors.add(String.format(VAL_AT_MOST, field, maxLength));
            return null;
        }
        if (t.chars().anyMatch(c -> Character.isISOControl(c) && c != '\n' && c != '\r' && c != '\t')) {
            errors.add(String.format(VAL_CONTROL_CHARACTERS, field));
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
                throw RtsApiException.invalid(String.join(VAL_SEPARATOR, list.subList(0, Math.min(list.size(), MAX_ERRORS))));
            }
        }
    }
}
