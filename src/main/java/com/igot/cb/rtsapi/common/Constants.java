package com.igot.cb.rtsapi.common;

import java.time.Duration;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.List;

/**
 * Fixed names and values of the RTS REST APIs (same idea as Constants in the other iGOT services): Cassandra tables
 * and columns, CQL fragments, JSON field names of requests / responses / the library index, status values and
 * caller-facing messages. Error codes are in {@link ErrorCodes}.
 */
public final class Constants {

    private Constants() {
    }

    // ── Cassandra tables (keyspace from rtsapi.cassandra.keyspace) ──────────
    public static final String TABLE_RTS_QUESTION_GROUP = "rts_question_group";
    public static final String TABLE_RTS_QUESTION = "rts_question";
    public static final String TABLE_RTS_SESSION_LINK = "rts_session_link";
    public static final String TABLE_RTS_RESPONSE = "rts_response";

    // ── Cassandra columns ──────────
    public static final String PROGRAM_ID = "program_id";
    public static final String SESSION_ID = "session_id";
    public static final String GROUP_ID = "group_id";
    public static final String BATCH_ID = "batch_id";
    public static final String QUESTION_ID = "question_id";
    public static final String TITLE = "title";
    public static final String DESCRIPTION = "description";
    public static final String SOURCE_GROUP_ID = "source_group_id";
    public static final String STATUS = "status";
    public static final String TYPE = "type";
    public static final String MODE = "mode";
    public static final String BODY = "body";
    public static final String MAX_CHARS = "max_chars";
    public static final String CREATED_BY = "created_by";
    public static final String CREATED_ON = "created_on";
    public static final String UPDATED_BY = "updated_by";
    public static final String UPDATED_ON = "updated_on";
    // rts_session_link (one row per launch of a group in a batch session)
    public static final String ADDED_BY = "added_by";
    public static final String ADDED_ON = "added_on";
    public static final String RTS_CODE = "rts_code";
    public static final String LIVE_STATUS = "live_status";
    public static final String LAUNCHED_BY = "launched_by";
    public static final String LAUNCHED_ON = "launched_on";
    public static final String ENDED_BY = "ended_by";
    public static final String ENDED_ON = "ended_on";
    public static final String END_REASON = "end_reason";
    public static final String JOINED_COUNT = "joined_count";
    public static final String SOURCE_PROGRAM_ID = "source_program_id";
    public static final String SOURCE_SESSION_ID = "source_session_id";
    // rts_response (written by the rts.response consumer, Tech Design 4.6.1)
    public static final String USER_ID = "user_id";
    public static final String USER_NAME = "user_name";
    public static final String ANSWER = "answer";
    public static final String IS_CORRECT = "is_correct";
    public static final String ANSWERED_ON = "answered_on";
    public static final String PUSH_SEQ = "push_seq";
    public static final String CLOSED_ON = "closed_on";
    public static final String CLOSED_REASON = "closed_reason";
    // rts_session_link end of a live session, also written by the rts.response consumer (columns above)
    public static final String RESPONDER_COUNT = "responder_count";

    // ── rts.response events (Kafka, from the WebSocket module; Tech Design 4.6.1) ──────────
    public static final String EVT_QUESTION_RESPONSES = "RTS_QUESTION_RESPONSES";
    public static final String EVT_SESSION_ENDED = "RTS_SESSION_ENDED";
    public static final String EVT_EID = "eid";
    public static final String EVT_EVENT_ID = "eventId";
    public static final String EVT_PROGRAM_ID = "programId";
    public static final String EVT_BATCH_ID = "batchId";
    public static final String EVT_SESSION_ID = "sessionId";
    /** The interaction id in the event (= KEY_GROUP_ID); events queued before the rename carry LEGACY_KEY_GROUP_ID. */
    public static final String EVT_GROUP_ID = "rtsQuestionGroupId";
    public static final String EVT_QUESTION_ID = "questionId";
    public static final String EVT_PUSH_SEQ = "pushSeq";
    public static final String EVT_CLOSED_REASON = "closedReason";
    public static final String EVT_CLOSED_ON = "closedOn";
    public static final String EVT_RESPONSES = "responses";
    public static final String EVT_USER_ID = "userId";
    public static final String EVT_NAME = "name";
    public static final String EVT_ANSWER = "answer";
    public static final String EVT_IS_CORRECT = "isCorrect";
    public static final String EVT_ANSWERED_ON = "answeredOn";
    public static final String EVT_END_REASON = "endReason";
    public static final String EVT_ENDED_ON = "endedOn";
    public static final String EVT_ENDED_BY = "endedBy";
    public static final String EVT_JOINED_COUNT = "joinedCount";

    // ── CQL fragments (CassandraUtil) ──────────
    public static final String INSERT_INTO = "INSERT INTO ";
    public static final String SELECT = "SELECT ";
    public static final String FROM = " FROM ";
    public static final String UPDATE = "UPDATE ";
    public static final String SET = " SET ";
    public static final String DELETE_FROM = "DELETE FROM ";
    public static final String WHERE = " WHERE ";
    public static final String AND = " AND ";
    public static final String LIMIT = " LIMIT ";
    public static final String ALL_COLUMNS = "*";
    public static final String DOT = ".";
    public static final String COMMA = ",";
    public static final String COMMA_SPACE = ", ";
    public static final String QUE_MARK = "?";
    public static final String OPEN_BRACE = " (";
    public static final String VALUES_WITH_BRACE = ") VALUES (";
    public static final String CLOSING_BRACE = ")";
    public static final String EQUAL_WITH_QUE_MARK = " = ?";
    public static final String IN_WITH_QUE_MARK = " IN ?";

    // ── JSON fields: API responses, question body and library index ──────────
    /** API name of an interaction's id (request / response fields, path variable); stored as group_id. */
    public static final String KEY_GROUP_ID = "rtsQuestionGroupId";
    public static final String KEY_PROGRAM_ID = "programId";
    public static final String KEY_SESSION_ID = "sessionId";
    public static final String KEY_BATCH_ID = "batchId";
    public static final String KEY_TITLE = "title";
    public static final String KEY_DESCRIPTION = "description";
    public static final String KEY_STATUS = "status";
    public static final String KEY_CREATED_BY = "createdBy";
    public static final String KEY_CREATED_ON = "createdOn";
    public static final String KEY_UPDATED_ON = "updatedOn";
    public static final String KEY_QUESTION_COUNT = "questionCount";
    public static final String KEY_QUESTIONS = "questions";
    public static final String KEY_QUESTION_ID = "questionId";
    public static final String KEY_UPDATE_QUESTIONS = "updateQuestions";
    public static final String KEY_ADD_QUESTIONS = "addQuestions";
    public static final String KEY_REMOVE_QUESTION_IDS = "removeQuestionIds";
    public static final String KEY_ADDED_QUESTION_IDS = "addedQuestionIds";
    public static final String KEY_TYPE = "type";
    public static final String KEY_MODE = "mode";
    public static final String KEY_TEXT = "text";
    public static final String KEY_QUESTION_IMAGE_URL = "questionImageUrl";
    public static final String KEY_OPTIONS = "options";
    public static final String KEY_ID = "id";
    public static final String KEY_IMAGE_URL = "imageUrl";
    public static final String KEY_CORRECT_OPTION_IDS = "correctOptionIds";
    public static final String KEY_MAX_CHARS = "maxChars";
    public static final String KEY_SOURCE_GROUP_ID = "sourceRtsQuestionGroupId";
    /** The interaction id's name before 8 Dec 2026, still read where old values may be around (queued events). */
    public static final String LEGACY_KEY_GROUP_ID = "groupId";
    public static final String KEY_LOCKED = "locked";

    // ── Status values ──────────
    public static final String STATUS_ACTIVE = "ACTIVE";
    public static final String STATUS_DELETED = "DELETED";
    /** Launched in at least one batch session: no more update or delete; still read, listed and copied. */
    public static final String STATUS_LOCKED = "LOCKED";
    public static final String LIVE_STATUS_NOT_STARTED = "NOT_STARTED";
    public static final String LIVE_STATUS_LIVE = "LIVE";
    public static final String LIVE_STATUS_ENDED = "ENDED";
    /**
     * #14 connect: the run can't be joined or launched, answered 200 with only liveStatus and message (no pass): it has
     * ended, its session's day hasn't come yet, or its session's day has passed without a launch.
     */
    public static final String LIVE_STATUS_RUN_ENDED = "RTS_RUN_ENDED";
    public static final String LIVE_STATUS_SESSION_NOT_STARTED = "RTS_SESSION_NOT_STARTED";
    public static final String LIVE_STATUS_SESSION_EXPIRED = "RTS_SESSION_EXPIRED";

    // ── Elasticsearch ──────────
    public static final String ES_DOC_PATH = "/{index}/_doc/{id}";
    public static final String ES_SEARCH_PATH = "/{index}/_search";
    public static final String ES_FROM = "from";
    public static final String ES_SIZE = "size";
    public static final String ES_QUERY = "query";
    public static final String ES_BOOL = "bool";
    public static final String ES_FILTER = "filter";
    public static final String ES_MUST_NOT = "must_not";
    public static final String ES_TERM = "term";
    public static final String ES_TERMS = "terms";
    public static final String ES_EXISTS = "exists";
    public static final String ES_FIELD = "field";
    public static final String ES_SORT = "sort";
    public static final String ES_ORDER_DESC = "desc";
    public static final String ES_ORDER_ASC = "asc";
    /** The interaction id field of the library index (mapping is dynamic: strict; internal, not the API name). */
    public static final String ES_FIELD_GROUP_ID = "groupId";
    public static final String ES_SOURCE = "_source";
    public static final String ES_HITS = "hits";
    public static final String ES_TOTAL = "total";
    public static final String ES_VALUE = "value";

    // ── Caller-facing messages (params.errmsg) ──────────
    public static final String MSG_COPY_SOURCE_INVALID = "The interaction being copied no longer meets the current rules: %s";
    public static final String MSG_SESSION_NOT_FOUND = "Session not found in this program";
    public static final String MSG_GROUP_NOT_FOUND = "Interaction not found";
    public static final String MSG_GROUP_DELETED = "This interaction has been deleted";
    public static final String MSG_GROUP_CHANGED = "This interaction was changed after you opened it; reload and try again";
    public static final String MSG_GROUP_LOCKED = "This interaction has been launched and can no longer be changed";
    public static final String MSG_BODY_NOT_READ = "Stored question data could not be read, please contact support";
    public static final String MSG_SESSION_RESOURCE_LIMIT = "This session already has %d resources";
    public static final String MSG_BATCH_SESSION_RESOURCE_LIMIT = "This batch already has %d interactions in this session";
    public static final String MSG_BODY_NOT_WRITTEN = "Question data could not be saved, please try again";
    public static final String VAL_CREATED_BY_FILTER = "%s: must be a user id (leave it out for all)";
    public static final String VAL_CREATED_BY_SELF = "%s: must be your own user id when programId is left out";
    public static final String VAL_MIN = "%s: must be %d or more";
    public static final String VAL_RANGE = "%s: must be %d-%d";
    public static final String VAL_PAGE_WINDOW = "page: (page + 1) x limit must be %d or less";
    public static final String MSG_PROGRAM_NOT_FOUND = "Program not found";
    public static final String MSG_CONTENT_CREATOR_ONLY = "Only a content creator of this program can do this";
    public static final String MSG_CONTENT_CREATOR_ROLE_ONLY = "Only a content creator can do this";
    public static final String MSG_AUTHOR_ROLE_ONLY = "Only a content creator, coordinator or trainer can do this";
    public static final String MSG_COORDINATOR_ONLY = "Only a coordinator or trainer of this program can do this";
    public static final String MSG_BATCH_MANAGER_ONLY = "You can't manage interactions of this batch";
    public static final String MSG_PROGRAM_ITEM_OWNER_ONLY =
            "Only its creator or a Program Coordinator of this program can change this interaction";
    public static final String MSG_BATCH_NOT_FOUND = "Batch not found in this program";
    public static final String MSG_BATCH_CLOSED = "This batch has ended";
    public static final String MSG_BATCH_NOT_STARTED = "This batch hasn't started yet";
    public static final String MSG_GROUP_NOT_IN_BATCH = "This interaction belongs to another batch";
    public static final String MSG_RUN_ENDED = "This live interaction has ended";
    public static final String MSG_NOT_LIVE = "This live interaction hasn't started yet";
    /** #14 connect messages; %s = the session's day (SESSION_DAY_FORMAT). */
    public static final String MSG_RUN_ENDED_ON = "This live interaction ended on %s";
    public static final String MSG_SESSION_STARTS_ON = "This live interaction will start on %s";
    public static final String MSG_SESSION_EXPIRED_ON =
            "This live interaction was scheduled on %s and can no longer be started";
    public static final String MSG_INVALID_CODE = "The join code is not correct";
    public static final String MSG_NOT_ENROLLED = "You are not enrolled in this batch";
    public static final String MSG_STAGE_COORDINATORS_ONLY = "Stage View is for coordinators";
    public static final String MSG_STAGE_ONLY_WITHOUT_BATCH_RIGHTS = "You can watch this batch's live interaction in Stage View only";
    public static final String MSG_EDITED_WHILE_LAUNCHING = "This interaction was just edited, please launch again";
    public static final String MSG_UNAUTHORIZED = "Missing or invalid x-authenticated-user-token";
    public static final String MSG_TRY_AGAIN = "Service temporarily unavailable, please try again";
    public static final String DEFAULT_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'";
    // #6 search paging defaults, used when rtsapi.search.* is not set (or 0)
    // Program Coordinators and trainers (batch interactions), used when rtsapi.coordination.* is not set
    public static final List<String> DEFAULT_COORDINATOR_ROLES = List.of("PROGRAM_COORDINATOR", "BP_PROGRAM_TRAINER");
    public static final String DEFAULT_CB_EXT_BASE_URL = "http://sb-cb-ext-service:7001";
    public static final String DEFAULT_COORDINATORS_PATH = "/v1/program/{id}/coordinators";
    public static final int DEFAULT_CB_EXT_TIMEOUT_SECONDS = 3;
    public static final int DEFAULT_COORDINATOR_CACHE_MINUTES = 5;
    public static final int DEFAULT_MAX_RESOURCES_PER_BATCH_SESSION = 3;
    // program metadata batchSettings: [{coordinatorType: NATIONAL_LEAD_TRAINER, activities: [MANAGE_OWN_BATCHES]}]
    public static final String CONTENT_BATCH_SETTINGS = "batchSettings";
    public static final String CONTENT_COORDINATOR_TYPE = "coordinatorType";
    public static final String CONTENT_ACTIVITIES = "activities";
    public static final String MANAGE_ALL_BATCHES = "MANAGE_ALL_BATCHES";
    public static final String MANAGE_OWN_BATCHES = "MANAGE_OWN_BATCHES";
    /** The coordinator role (not a trainer type) in cb-ext's program_coordinator_role, as an upper-case code. */
    public static final String ROLE_PROGRAM_COORDINATOR = "PROGRAM_COORDINATOR";
    /** #14 validate roles in the room (the WebSocket pass). */
    public static final String ROLE_COORDINATOR = "COORDINATOR";
    public static final String ROLE_PARTICIPANT = "PARTICIPANT";
    // cb-ext GET /v1/program/{id}/coordinators: result.coordinators[{userId, roleId, trainerType, isCoTrainer}]
    public static final String CB_EXT_RESULT = "result";
    public static final String CB_EXT_COORDINATORS = "coordinators";
    public static final String CB_EXT_USER_ID = "userId";
    public static final String CB_EXT_TRAINER_TYPE = "trainerType";
    // sunbird_courses.course_batch (owned by course-service; read only)
    public static final String TABLE_COURSE_BATCH = "course_batch";
    public static final String COURSE_ID = "courseid";
    public static final String COURSE_BATCH_ID = "batchid";
    public static final String BATCH_CREATED_BY = "createdby";
    public static final String BATCH_COTRAINERS = "cotrainers";
    /** course_batch dates (timestamps, a calendar day saved by course-service); compared as days in BATCH_ZONE. */
    public static final String BATCH_START_DATE = "start_date";
    public static final String BATCH_END_DATE = "end_date";
    /** The zone batch days are set in (course-service saves them for IST). */
    public static final ZoneId BATCH_ZONE = ZoneId.of("Asia/Kolkata");
    // sunbird_courses enrolment tables (owned by course-service; read only). Key (userid, courseid, batchid).
    // user_enrolments_v2 holds current enrolments (blended programs among them); user_enrolments the older ones.
    public static final String TABLE_USER_ENROLMENTS_V2 = "user_enrolments_v2";
    public static final String TABLE_USER_ENROLMENTS = "user_enrolments";
    /** rtsapi.cassandra.enrolment-tables when not set: v2 first, then the older table. */
    public static final List<String> DEFAULT_ENROLMENT_TABLES = List.of(TABLE_USER_ENROLMENTS_V2,
            TABLE_USER_ENROLMENTS);
    public static final String ENROLMENT_USER_ID = "userid";
    public static final String ENROLMENT_ACTIVE = "active";
    public static final int DEFAULT_SEARCH_LIMIT = 20;
    public static final int DEFAULT_SEARCH_MAX_LIMIT = 50;
    /** (page + 1) x limit at most; well below Elasticsearch's index.max_result_window (10000). */
    public static final int DEFAULT_SEARCH_MAX_RESULT_WINDOW = 1000;
    public static final String MSG_SEARCH_LIMITS_INVALID =
            "rtsapi.search.default-limit (%d) must not be more than rtsapi.search.max-limit (%d)";
    // one log line per API call (ApiCallLog) and library search (Elasticsearch)
    public static final String LOG_ERR_DETAIL = " err=%s errmsg=\"%s\"";
    public static final String LOG_ERR_CODE = " err=%s";
    public static final int ES_RETRY_BACKOFF_MILLIS = 200;
    public static final int MAX_LOGGED_VALUE_CHARS = 40;
    public static final String MSG_SERVER_ERROR = "Something went wrong, please try again";
    public static final String MSG_TOO_MANY_REQUESTS = "Too many requests, please wait a minute";
    public static final String MSG_TOO_MANY_WRONG_CODES = "Too many wrong codes, please try again later";
    public static final String MSG_CONTENT_TYPE_JSON = "Content-Type must be application/json";
    public static final String MSG_BODY_REQUIRED = "request body is required";
    public static final String MSG_BODY_TOO_LARGE = "Request body is larger than %d bytes";
    public static final String MSG_UNKNOWN_FIELD = "Unknown field";
    public static final String MSG_UNKNOWN_FIELD_NAMED = "Unknown field: %s";
    public static final String MSG_MALFORMED_JSON = "Malformed JSON or wrong field type";

    // ── Internal errors (CassandraUtil; never sent to callers) ──────────
    public static final String ERR_NOT_IDENTIFIER = "not a CQL identifier: ";
    public static final String ERR_KEY_REQUIRED = "a key is required";
    public static final String ERR_COLUMN_REQUIRED = "at least one column is required";
    public static final String ERR_LIMIT = "limit must be positive";
    /** What failed, for the log line of a Cassandra error. */
    public static final String OP_INSERT = "insert into ";
    public static final String OP_CONDITIONAL_INSERT = "conditional insert into ";
    public static final String OP_BATCH_INSERT = "batch insert";
    public static final String OP_BATCH_WRITE = "batch write";
    public static final String OP_READ = "read from ";
    public static final String OP_UPDATE = "update of ";
    public static final String OP_CONDITIONAL_UPDATE = "conditional update of ";
    public static final String OP_DELETE = "delete from ";

    // ── Validation messages: "<field path>: <problem>" (QuestionGroupValidator) ──────────
    public static final String VAL_REQUIRED = "%s: is required";
    public static final String VAL_QUESTIONS_COUNT = "%s: 1-%d questions are required";
    public static final String VAL_LIST_SIZE = "%s: at most %d";
    public static final String VAL_QUESTION_ID = "%s: must be a questionId returned by the last read";
    public static final String VAL_DUPLICATE_QUESTION_ID = "%s: questionId given more than once";
    public static final String VAL_NOTHING_TO_CHANGE =
            "request: nothing to change (send title, description, updateQuestions, addQuestions or removeQuestionIds)";
    public static final String VAL_NOT_A_QUESTION = "%s: %s is not a question of this interaction";
    public static final String VAL_FINAL_QUESTIONS_COUNT = "questions: 1-%d questions must remain (would be %d)";
    public static final String VAL_TYPE = "%s: must be one of SINGLE, MULTI, TEXT, WORD_CLOUD";
    public static final String VAL_MODE = "%s: must be GRADED or POLL";
    public static final String VAL_FREE_TEXT_ONLY = "%s: only for TEXT and WORD_CLOUD";
    public static final String VAL_OPTIONS_COUNT = "%s: %d-%d options are required";
    public static final String VAL_OPTION_ID = "%s: 1-20 letters, digits, - or _";
    public static final String VAL_DUPLICATE_OPTION_ID = "%s: duplicate option id";
    public static final String VAL_DUPLICATE_OPTION_TEXT = "%s: duplicate option text";
    public static final String VAL_CORRECT_OPTION_IDS = "%s: must be ids of this question's options, without repeats";
    public static final String VAL_SINGLE_ONE_CORRECT = "%s: a SINGLE question has exactly one correct option";
    public static final String VAL_POLL_NO_CORRECT = "%s: a POLL question has no correct options";
    public static final String VAL_CHOICE_ONLY = "%s: only for SINGLE and MULTI";
    public static final String VAL_GRADED_CHOICE_ONLY = "%s: only for GRADED SINGLE and MULTI";
    public static final String VAL_MAX_CHARS_RANGE = "%s: must be 1-%d for %s";
    public static final String VAL_BATCH_ID = "%s: 1-64 letters, digits, - or _";
    public static final String VAL_NEEDS_PROGRAM_ID = "%s: only with programId";
    public static final String VAL_BATCH_COPY_SAME_PROGRAM = "%s: copying to a batch is only within the same program";
    public static final String VAL_AT_MOST = "%s: at most %d characters";
    public static final String VAL_IMAGE_URL = "%s: must be an https URL from the image upload";
    public static final String VAL_CONTENT_ID = "%s: must be a content id (do_...)";
    public static final String VAL_TIMESTAMP = "%s: must be the updatedOn returned by the last read, unchanged";
    public static final String VAL_CONTROL_CHARACTERS = "%s: contains control characters";
    public static final String VAL_SEPARATOR = "; ";
    /** Field paths in validation messages: questions[0], questions[0].options[1].text ... */
    public static final String FIELD_INDEX = "%s[%d]";
    public static final String FIELD_CHILD = "%s.%s";
    public static final String FIELD_REQUEST = "request";

    // ── Question modes ──────────
    public static final String MODE_GRADED = "GRADED";
    public static final String MODE_POLL = "POLL";

    // ── Request / response envelope (platform format) ──────────
    public static final String API_VERSION = "v1";
    public static final String KEY_RESMSGID = "resmsgid";
    public static final String KEY_MSGID = "msgid";
    public static final String KEY_ERR = "err";
    public static final String KEY_ERRMSG = "errmsg";
    public static final String KEY_VER = "ver";
    public static final String KEY_TS = "ts";
    public static final String KEY_PARAMS = "params";
    public static final String KEY_RESPONSE_CODE = "responseCode";
    public static final String KEY_RESULT = "result";
    public static final String PARAMS_SUCCESSFUL = "SUCCESSFUL";
    public static final String PARAMS_FAILED = "FAILED";
    public static final String RESPONSE_CODE_OK = "OK";
    public static final String RESPONSE_CODE_UNAUTHORIZED = "UNAUTHORIZED";
    public static final String RESPONSE_CODE_FORBIDDEN = "FORBIDDEN";
    public static final String RESPONSE_CODE_NOT_FOUND = "RESOURCE_NOT_FOUND";
    public static final String RESPONSE_CODE_CLIENT_ERROR = "CLIENT_ERROR";
    public static final String RESPONSE_CODE_SERVER_ERROR = "SERVER_ERROR";

    // ── HTTP ──────────
    // paths as in the API contract (base path /rts/v1); path variables / query param use the KEY_* names
    // (programId, groupId, sessionId), the same names as in the request and response JSON
    public static final String API_BASE_PATH = "/rts/v1";
    /** #1 Create: POST /rts/v1/question-group */
    public static final String PATH_QUESTION_GROUP = API_BASE_PATH + "/question-group";
    /** #3 Update (PUT), #4 Delete (DELETE): /rts/v1/program/{programId}/question-group/{rtsQuestionGroupId} */
    public static final String PATH_PROGRAM_QUESTION_GROUP = API_BASE_PATH + "/program/{" + KEY_PROGRAM_ID
            + "}/question-group/{" + KEY_GROUP_ID + "}";
    public static final String API_ID_GROUP_CREATE = "api.rts.group.create";
    public static final String API_ID_GROUP_READ = "api.rts.group.read";
    public static final String API_ID_GROUP_UPDATE = "api.rts.group.update";
    public static final String API_ID_GROUP_PATCH = "api.rts.group.patch";
    public static final String API_ID_GROUP_DELETE = "api.rts.group.delete";
    /** #6 Search interactions (library): POST /rts/v1/question-group/search */
    /** #2 Read (POST, ids in the body) */
    public static final String PATH_QUESTION_GROUP_READ = PATH_QUESTION_GROUP + "/read";
    public static final String PATH_QUESTION_GROUP_SEARCH = PATH_QUESTION_GROUP + "/search";
    public static final String API_ID_GROUP_SEARCH = "api.rts.group.search";
    // #6 search request / response
    public static final String KEY_FILTERS = "filters";
    public static final String KEY_PAGE = "page";
    public static final String KEY_LIMIT = "limit";
    public static final String KEY_TOTAL_COUNT = "totalCount";
    public static final String KEY_ITEMS = "items";
    /** #5 Copy interaction: POST /rts/v1/question-group/copy */
    public static final String PATH_QUESTION_GROUP_COPY = PATH_QUESTION_GROUP + "/copy";
    public static final String API_ID_GROUP_COPY = "api.rts.group.copy";
    public static final String API_ID_CONNECT = "api.rts.live-interaction.connect";

    // ---------------------------------------------------------------- reports (after a run has ended)
    public static final String PATH_LIVE_INTERACTION = API_BASE_PATH + "/live-interaction";
    /** Download one CSV (reportType RESPONDENTS / QUESTION_RESULTS), as the sample reports. */
    public static final String PATH_REPORT = PATH_LIVE_INTERACTION + "/report";
    /** The Reports tab: question cards (JSON). */
    public static final String PATH_REPORT_SUMMARY = PATH_REPORT + "/summary";
    /** "Who responded" of one question card (JSON). */
    public static final String PATH_REPORT_RESPONDENTS = PATH_REPORT + "/respondents";
    public static final String API_ID_REPORT = "api.rts.live-interaction.report";
    public static final String API_ID_REPORT_SUMMARY = "api.rts.live-interaction.report.summary";
    public static final String API_ID_REPORT_RESPONDENTS = "api.rts.live-interaction.report.respondents";
    public static final String MSG_SESSION_NOT_ENDED = "Report will be available after the session ends";
    public static final String MSG_QUESTION_NOT_IN_GROUP = "Question not found in this interaction";
    public static final String MSG_OPTION_NOT_FOUND = "Option not found in this question";
    public static final String VAL_REPORT_TYPE = "reportType: must be RESPONDENTS or QUESTION_RESULTS";
    public static final String VAL_REPORT_QUESTION_ID = "%s: must be a questionId of this interaction";
    public static final String VAL_REPORT_OPTION_ID = "%s: 1-20 letters, digits, - or _";
    public static final String VAL_REPORT_WORD = "%s: 1-%d characters";
    public static final String VAL_REPORT_OPTION_OR_WORD = "optionId and word: give one or neither";
    public static final String VAL_REPORT_OPTION_CHOICE_ONLY = "optionId: only for single and multiple choice questions";
    public static final String VAL_REPORT_WORD_CLOUD_ONLY = "word: only for word cloud questions";
    public static final int MAX_REPORT_WORD_LENGTH = 100;
    public static final String MEDIA_TYPE_CSV = "text/csv;charset=UTF-8";
    public static final String KEY_LIVE_STATUS = "liveStatus";
    public static final String KEY_MESSAGE = "message";
    public static final String KEY_LAUNCHED_ON = "launchedOn";
    public static final String KEY_ENDED_ON = "endedOn";
    public static final String KEY_END_REASON = "endReason";
    /** Fields of a launch in Redis (RtsSessionStoreImpl); redis/launch-end.lua writes liveStatus and the ended ones. */
    public static final String KEY_RTS_CODE = "rtsCode";
    public static final String KEY_LAUNCHED_BY = "launchedBy";
    public static final String KEY_ENDED_BY = "endedBy";
    /**
     * A launch's Redis key lives this long when the session's day is known: launch is allowed only on that day, so 24h
     * from any launch time outlives every LAUNCH that could follow.
     */
    public static final Duration LAUNCH_KEY_TTL = Duration.ofDays(1);
    /** Without a session day, a launch's Redis key lives until this long after the end of the batch's last day. */
    public static final Duration LAUNCH_KEY_GRACE = Duration.ofHours(1);
    /** How long an interaction's status stays in Redis after its last change (it is seeded again from Cassandra). */
    public static final Duration INTERACTION_STATUS_TTL = Duration.ofDays(30);
    public static final String KEY_RESPONDER_COUNT = "responderCount";
    public static final String KEY_OPTION_ID = "optionId";
    public static final String KEY_WORD = "word";
    public static final String KEY_REPORT_TYPE = "reportType";
    /** Report JSON (Reports tab cards, "Who responded"). */
    public static final String KEY_QUESTION_NO = "questionNo";
    public static final String KEY_RESPONSE_COUNT = "responseCount";
    public static final String KEY_CORRECT_COUNT = "correctCount";
    public static final String KEY_CORRECT_PERCENT = "correctPercent";
    public static final String KEY_CORRECT = "correct";
    public static final String KEY_COUNT = "count";
    public static final String KEY_PERCENT = "percent";
    public static final String KEY_TEXT_ANSWERS = "textAnswers";
    public static final String KEY_USER_ID = "userId";
    public static final String KEY_NAME = "name";
    public static final String KEY_ANSWERED_ON = "answeredOn";
    public static final String KEY_IS_CORRECT = "isCorrect";
    public static final String KEY_RESPONDENTS = "respondents";
    public static final String KEY_INCORRECT_COUNT = "incorrectCount";
    /** An option's letter on screen (A, B, …). */
    public static final String KEY_LABEL = "label";
    /** "Who responded" of a graded multiple choice question, as Correct / Incorrect groups. */
    public static final String KEY_RESPONDER_GROUPS = "responderGroups";
    /** A graded question's "Who responded" group (CORRECT / INCORRECT), the letters chosen and the correct ones. */
    public static final String KEY_OUTCOME = "outcome";
    public static final String OUTCOME_CORRECT = "CORRECT";
    public static final String OUTCOME_INCORRECT = "INCORRECT";
    public static final String KEY_CHOICE_LABELS = "choiceLabels";
    public static final String KEY_CORRECT_LABELS = "correctLabels";
    /** Fields of a saved answer (rts_response.answer): {"choice":[..]} | {"text":".."} | {"words":[..]}. */
    public static final String KEY_REPORT_CHOICE = "choice";
    public static final String KEY_REPORT_WORDS = "words";
    /** Size of a returned file, in the API log line. */
    public static final String KEY_BYTES = "bytes";
    // #5 copy request
    public static final String KEY_TARGET = "target";
    /** Added to the source title when the copy request has no title. */
    public static final String COPY_TITLE_SUFFIX = " (Copy)";
    public static final String HEADER_USER_TOKEN = "x-authenticated-user-token";
    public static final String HEADER_REQUEST_ID = "X-Request-ID";
    public static final String BEARER_PREFIX = "Bearer ";
    public static final String HEADER_AUTHORIZATION = "Authorization";

    // ── connect API (POST /rts/v1/live-interaction/connect) ─────────────
    public static final String CONNECT_PATH = PATH_LIVE_INTERACTION + "/connect";
    public static final String MSG_CONNECT_INVALID =
            "action must be LAUNCH or JOIN, view DECK or STAGE; ids and rtsCode well formed";
    public static final String MSG_CONNECT_TRY_AGAIN = "Temporary problem, please retry";
    /** Code IdentityVerifier gives a bad token; the connect API answers it as RTS_UNAUTHORIZED. */
    public static final String ERR_UNAUTHENTICATED = "UNAUTHENTICATED";
    public static final String KEY_PASS = "pass";
    public static final String KEY_EXPIRES_IN = "expiresIn";
    public static final String KEY_WS_URL = "wsUrl";
    public static final String KEY_ROLE = "role";
    public static final String KEY_VIEW = "view";
    public static final String KEY_USER_NAME = "userName";
    public static final String KEY_ROOM_KEY = "roomKey";
    public static final String KEY_QR_DATA = "qrData";
    public static final String KEY_QR_IMAGE = "qrImage";
    /** Placeholders in rts.auth.join-link. */
    public static final String JOIN_LINK_PROGRAM_ID = "{programId}";
    public static final String JOIN_LINK_BATCH_ID = "{batchId}";
    public static final String JOIN_LINK_SESSION_ID = "{sessionId}";
    public static final String JOIN_LINK_GROUP_ID = "{" + KEY_GROUP_ID + "}";
    public static final String JOIN_LINK_CODE = "{code}";

    // ── content-service content read (JSON keys / values) ───────────────
    public static final String CONTENT_RESULT = "result";
    public static final String CONTENT_CONTENT = "content";
    public static final String CONTENT_IDENTIFIER = "identifier";
    public static final String CONTENT_NAME = "name";
    public static final String CONTENT_STATUS = "status";
    public static final String CONTENT_CHANNEL = "channel";
    public static final String CONTENT_CREATED_BY = "createdBy";
    public static final String CONTENT_CREATOR_IDS = "creatorIDs";
    public static final String CONTENT_CREATOR_CONTACTS = "creatorContacts";
    public static final String CONTENT_KEY_ID = "id";
    public static final String CONTENT_PRIMARY_CATEGORY = "primaryCategory";
    public static final String CONTENT_SESSION_RESOURCES = "sessionResources";
    public static final String CONTENT_CHILDREN = "children";
    public static final String CONTENT_CHILD_NODES = "childNodes";
    /** Query parameter of content-service's read: the fields to return. */
    public static final String CONTENT_PARAM_FIELDS = "fields";
    /** The program fields the RTS APIs use (ProgramView); childNodes = ids of every node under the program. */
    public static final String CONTENT_PROGRAM_FIELDS = String.join(",", CONTENT_IDENTIFIER, CONTENT_NAME,
            CONTENT_STATUS, CONTENT_CHANNEL, CONTENT_CREATED_BY, CONTENT_CREATOR_IDS, CONTENT_CREATOR_CONTACTS,
            CONTENT_BATCH_SETTINGS, CONTENT_CHILD_NODES);
    /** The session fields the RTS APIs use: is it an Offline Session, and what it links. */
    public static final String CONTENT_SESSION_FIELDS = String.join(",", CONTENT_IDENTIFIER, CONTENT_STATUS,
            CONTENT_PRIMARY_CATEGORY, CONTENT_SESSION_RESOURCES);
    public static final String CONTENT_STATUS_RETIRED = "Retired";
    public static final String PRIMARY_CATEGORY_OFFLINE_SESSION = "Offline Session";

    // ── "Use existing": where a linked interaction lives (session / batch metadata entries) ──────────
    /** course_batch column holding the batch's JSON metadata (sessionDetails_v2 among it). */
    public static final String BATCH_ATTRIBUTES = "batch_attributes";
    public static final String BATCH_SESSION_DETAILS_V2 = "sessionDetails_v2";
    public static final String BATCH_SESSION_RESOURCES = "resources";
    /** Day of a sessionDetails_v2 entry ("yyyy-MM-dd", a day in BATCH_ZONE); a live interaction launches on it only. */
    public static final String BATCH_SESSION_START_DATE = "startDate";
    /** The session's day as shown in #14 connect messages, e.g. "15 Dec 2026". */
    public static final DateTimeFormatter SESSION_DAY_FORMAT =
            DateTimeFormatter.ofPattern("dd MMM yyyy", Locale.ENGLISH);
    /** Keys of a resource entry, as the portal writes them when an interaction is linked from elsewhere. */
    public static final String RESOURCE_SOURCE_PROGRAM_ID = "sourceProgramId";
    public static final String RESOURCE_SOURCE_SESSION_ID = "sourceSessionId";
    /** The interaction id of a resource entry, under any of the names the portal has used. */
    public static final List<String> RESOURCE_GROUP_ID_KEYS = List.of(KEY_GROUP_ID, LEGACY_KEY_GROUP_ID,
            CONTENT_IDENTIFIER);
    /** Largest batch_attributes value parsed (characters); a larger one is treated as having no link. */
    public static final int MAX_BATCH_ATTRIBUTES_CHARS = 1_000_000;
    /** Most entries looked at in one sessionDetails_v2 / resources list. */
    public static final int MAX_METADATA_ENTRIES = 500;
    /** Elasticsearch GET of one document: true when the document exists. */
    public static final String ES_FOUND = "found";

    // ── Misc ──────────
    public static final String EMPTY = "";
    public static final String UNDERSCORE = "_";
    public static final String HTTPS = "https";
    public static final String PATH_SEPARATOR = "/";
    public static final String PARENT_PATH_SEGMENT = "/../";
    /** Fields of the rate-limit hash (RedisKeys.rateLimit): one counter per limit. */
    public static final String RATE_LIMIT_FIELD_WRITE = "write";
    public static final String RATE_LIMIT_FIELD_VALIDATE = "validate";
    public static final String RATE_LIMIT_FIELD_REPORT = "report";
    public static final String COLON = ":";
    public static final String GROUP_ID_PREFIX = "do_";
    public static final String GROUP_ID_RANDOM_FORMAT = "%06d";
    public static final String SECURE_RANDOM_ALGORITHM = "SHA1PRNG";
    /** Join code shown to learners: 6 digits. Codes may repeat across batches (rooms are keyed by the ids). */
    public static final int RTS_CODE_BOUND = 1_000_000;
    public static final String RTS_CODE_FORMAT = "%06d";
}
