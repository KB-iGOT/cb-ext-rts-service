-- Cassandra changes for the rts.response consumer (Tech Design 4.6.1). Keyspace: rtsapi.cassandra.keyspace
-- (RTSAPI_CASSANDRA_KEYSPACE, default sunbird_courses).

-- 1. New table: one row per learner per question, written when the question closes (RTS_QUESTION_RESPONSES).
--    The same event written twice leaves the same row (full primary key).
CREATE TABLE IF NOT EXISTS sunbird_courses.rts_response (
    program_id    text,
    batch_id      text,
    session_id    text,
    group_id      text,        -- the interaction (rtsQuestionGroupId)
    question_id   timeuuid,    -- = rts_question.question_id
    user_id       text,
    user_name     text,        -- the learner's name from the Kafka event, for reports and the CSV
    answer        text,        -- {"choice":["o2","o3"]} | {"text":".."} | {"words":[..]}
    is_correct    boolean,     -- GRADED questions only
    answered_on   timestamp,
    push_seq      int,         -- the question's place in the run (1, 2, ...)
    closed_on     timestamp,
    closed_reason text,        -- NEXT | STOPPED | TIMER | SESSION_END
    PRIMARY KEY ((program_id, batch_id, session_id, group_id), question_id, user_id)
);

-- 2. rts_session_link (exists: launch API) gets the end of the run (RTS_SESSION_ENDED).
--    Check first: DESCRIBE TABLE sunbird_courses.rts_session_link;
--    and run only the lines for columns that are not there (an existing column gives "Invalid column name ... conflicts").
--    The first four are also written by the WebSocket module's run-end record, so they may already be there.
ALTER TABLE sunbird_courses.rts_session_link ADD ended_by text;
ALTER TABLE sunbird_courses.rts_session_link ADD ended_on timestamp;
ALTER TABLE sunbird_courses.rts_session_link ADD end_reason text;
ALTER TABLE sunbird_courses.rts_session_link ADD joined_count int;
-- new with this consumer: distinct learners who answered at least one question
ALTER TABLE sunbird_courses.rts_session_link ADD responder_count int;
