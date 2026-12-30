# RTS WebSocket flow and implementation guide

This guide explains how the real-time survey WebSocket works, what each class under
`src/main/java/com/igot/cb/websocket` contributes, and which behaviors the integration tests cover.
The wire-level request and event reference is in [RTS-WebSocket-Protocol.md](RTS-WebSocket-Protocol.md).

## Architecture at a glance

- Each coordinator or participant has a WebSocket connection to one RTS pod.
- A pod owns its live socket objects and outbound queues. It does not own the authoritative room state.
- Redis stores the shared room state, participants, answers, one-time join passes, and pod/socket presence.
- Redis Lua scripts make cross-pod state transitions such as starting a room, joining, submitting an answer, and
  closing a question atomic.
- Redis Pub/Sub carries room events to every pod with sockets in that room. Each pod forwards events to its local
  sockets according to the audience (`PARTICIPANTS`, `COORDINATORS`, or `ALL`).
- Kafka receives one response event when a question closes and one session-ended event when the room ends. A Redis
  outbox retains events and retries them in order until acknowledged.

The room key is derived from `programId|batchId|sessionId|groupId` using SHA-256, encoded as base64url and truncated
to 22 characters. That `roomKey` is the Redis room identity and the `roomId` exposed in WebSocket messages. The
human-readable join code is not used as the room identity because it may repeat across groups.

## Connection and session flow

### 1. Validate identity and create a pass

Before every connection the client calls:

```http
POST /rtsapi/v1/program/{programId}/batch/{batchId}/session/{sessionId}/groups/{groupId}/validate
```

with a body like:

```json
{
  "request": {
    "action": "LAUNCH",
    "view": "DECK"
  }
}
```

The caller's token is supplied through `x-authenticated-user-token` or `Authorization`. The service verifies the
identity, asks `SessionAccess` to authorize the action, then stores a random, short-lived, single-use pass in Redis.
The pass contains the verified user ID/name, role, view, group IDs, and room key. A coordinator may connect as
`DECK` (controls) or `STAGE` (read-only display); participants always connect as `DECK`.

The validate call is repeated before every reconnect because a pass is consumed on first use. `SessionAccess` is
`CassandraSessionAccess`: coordinators from cb-ext, rights on the batch, enrolment, group placement and the join
code; LAUNCH locks the group and writes the batch session's `rts_session_link` row (see `LaunchService`).

### 2. Upgrade the HTTP request to WebSocket

The browser opens the configured WebSocket path, normally `/ws`, with `?pass=...`. `WebSocketConfig` maps that path
to `RtsWebSocketHandler`. There is no origin check: the socket is useless without a pass. The handler
atomically consumes the pass from Redis. Missing, invalid, expired, or already-used passes produce `ERROR
UNAUTHORIZED` and close with `4401`.

There is no other way in: identity and room never come from query parameters. A coordinator may reconnect with
`?resume=...` (the resume token from its `SESSION_STATE`) instead of a new pass.

### 3. Register the socket and send its initial state

The handler creates a `Conn` and asks `SessionManager` to join it. For normal protocol connections, the manager:

1. Records this pod's socket in Redis presence so another pod can clean it up if this pod crashes.
2. Remembers the room IDs, then atomically increments the participant socket count or records the coordinator
   control socket. The participant cap counts distinct learners, not tabs; the coordinator is not counted.
3. Adds the socket to this pod's local room set and subscribes the pod to that room's Pub/Sub channel.
4. Sends `SESSION_STATE` to the new socket.

The snapshot contains the current room status, role/view, connected learner count, and the current question (if
there is one). Coordinators also receive the roster of learners who have joined and their connected state. The
coordinator receives current text answers for a text question. A participant sees their own answer status, and sees
results or correct options only after the coordinator has revealed them. The service does not replay missed events or
previous questions; reconnect recovery is based on this snapshot.

An `ENDED` room still sends `SESSION_STATE` to a new socket and then closes it. An already-ended room cannot be
started again using the same group IDs; a new run uses a new group ID and therefore a new room key.

### 4. Wait in the lobby or start

The normal default is `rts.room.start-on-pc-join=false`: the room starts in `WAITING`, so participants may join
before the coordinator. The coordinator receives `PARTICIPANT_JOINED` events, including in the lobby. A
`START_SESSION` request changes the room to `LIVE` in Redis and broadcasts `SESSION_STARTED` to everyone.
Repeated starts do not create another room.

When `rts.room.start-on-pc-join=true`, connecting a coordinator starts a room that is not already running. The REST
`LAUNCH` action marks the batch session LIVE in `rts_session_link`; that is separate from the WebSocket room's
`START_SESSION` transition.

### 5. Push a question and collect answers

The coordinator sends `PUSH_QUESTION`. The server validates and snapshots the question in Redis, assigns a
room-scoped push ID (`P-1`, `P-2`, ...), and publishes `QUESTION_PUSHED` to participants and Stage View (without the correct options) and to every
coordinator's Deck (with them, so a co-trainer follows the PC). Supported types are
`SINGLE`, `MULTI`, `TEXT`, and `WORD_CLOUD`. Choice options have stable IDs and must number 2–20. The correct option
IDs are withheld from participants until `REVEAL_ANSWER`.

Participants send `SUBMIT_ANSWER` with the current `pushId`. A Redis script checks that the push is current, the
room is `LIVE`, answers are open, the deadline plus grace period has not passed, and that learner has not answered
the question already. It records the answer and updates counts atomically. A repeated push of the same question
gets a new push ID but does not permit the same learner to answer that question a second time.

The PC screen owns the countdown: the server provides `endsAt`, rejects late submissions after the configured
grace, but does not run a question timer. At zero, the PC sends `STOP_ANSWERS` with reason `TIMER`. The first
successful close wins across pods.

### 6. Show results, reveal answers, and move on

- `LIVE_STATS` and `LIVE_RESULTS` are sent to the coordinator while a live question is open, when values change.
- A short time after each push, `PUSH_DELIVERY` reports the number of local socket writes recorded across pods and
  any users whose socket write failed.
- `STOP_ANSWERS` closes the current question. `RESUME_ANSWERS` can reopen the same push.
- `SHOW_RESULTS` broadcasts counts to everyone; `HIDE_RESULTS` takes them off again (`RESULTS_HIDDEN`). Choice counts are keyed by option ID; multi-choice counts may add
  up to more than the total number of respondents.
- `REVEAL_ANSWER` is allowed for a graded choice question (broadcasts its correct option IDs) and for an open-ended
  question (broadcasts its answers so far, text only, without names).
- Pushing the next question closes an open previous question and broadcasts `ANSWERS_STOPPED` with reason
  `NEXT_QUESTION`.
- A recorded text response is sent live to coordinators through `LIVE_TEXT_ANSWERS`.
- Every recorded response (any type) sends `ANSWER_RECEIVED {pushId, questionId, userId, name, answeredOn}` with the
  answer (`choice`, `choiceLabels` and `isCorrect`, or `words`) to the coordinator's controls (not Stage View, not
  learners); a reconnecting PC gets the same learners in `SESSION_STATE` (`currentPush.responderGroups`): Correct /
  Incorrect for graded multiple choice, one group per option for the other choice questions; as `currentPush.responders` for word
  cloud and open-ended.

When a question closes, `RoomEvents` puts one `RTS_QUESTION_RESPONSES` record (with all answers and grading) in the
Redis outbox. The Kafka send is asynchronous to WebSocket I/O. If Kafka is unavailable, the outbox retains and
retries the event in order.

### 7. Disconnect, reconnect, and end behavior

- A participant's unexpected **last** socket closing causes `PARTICIPANT_LEFT`; a remaining tab or a quick
  reconnect for the same user prevents a false leave notification. An explicit participant `LEAVE` is clean and
  does not send `PARTICIPANT_LEFT`.
- If the last coordinator `DECK` socket is unexpectedly lost, the room becomes `PAUSED` and participants receive
  `COORDINATOR_AWAY`. New answers are refused while paused even if the current question's stored `answersOpen`
  flag remains true. A returning coordinator resumes the room and participants receive `COORDINATOR_BACK`.
- If the coordinator does not return within `rts.room.pc-wait-timeout`, any healthy pod can end the paused room.
- `STAGE` is read-only (apart from `PING` and `LEAVE`) and is not counted as a coordinator control socket. Closing
  Stage View does not pause or end the room.
- `END_SESSION` closes an open question, broadcasts `SESSION_ENDED`, and closes room sockets normally. A `LEAVE`
  from the last coordinator `DECK` socket also ends the room.
- Pods heartbeat in Redis. If a pod disappears without closing its sockets, another pod claims its stale socket
  records and performs the same cleanup once. On orderly pod shutdown, sockets are closed with status 1001 so
  clients can reconnect to another pod.
- Every socket has a bounded outbound queue. A client that cannot keep up is closed with 1008 rather than allowing
  unbounded memory growth. Server WebSocket pings and the idle timeout are controlled by `rts.ws.*`; application
  `PING` requests receive `PONG`.

## Purpose of each file under `websocket`

### `auth`

| File | Purpose |
|---|---|
| `ValidateController.java` | REST validate endpoint; verifies identity/access and issues a pass. |
| `SessionAccess.java` | Contract for the session/action authorization decision and its role/live-status result. |
| `JoinPasses.java` | Generates random pass values, applies the configured TTL, and consumes a pass once. |
| `AuthStore.java` | Pass persistence contract and shared role, view, and pass data types. |
| `RedisAuthStore.java` | Redis implementation of pass storage and atomic get-and-delete consumption. |

### `config`

| File | Purpose |
|---|---|
| `WebSocketConfig.java` | Maps the configured socket URL to the handler and configures the WebSocket upgrade. |
| `ShutdownCloser.java` | Closes sockets during application shutdown so clients can reconnect promptly. |

### `core`

| File | Purpose |
|---|---|
| `RtsWebSocketHandler.java` | Handles handshake/pass acceptance, creates the connection, sequences inbound frames, and runs socket cleanup. |
| `SessionManager.java` | Implements the room protocol and lifecycle: joins, snapshots, request routing, validation, broadcasts, and disconnect rules. |
| `Conn.java` | Per-socket state and bounded outbound frame queue; tracks role/view, activity, leave state, and slow-client failure. |
| `Frames.java` | Builds the JSON event, request-result, submit-result, and error envelopes. |

### `store`

| File | Purpose |
|---|---|
| `SessionStore.java` | Contract for shared room state, transitions, questions, answers, participants, counts, and delivery data. |
| `RedisSessionStore.java` | Redis implementation; Lua scripts make cross-pod check/update operations atomic. |
| `SessionView.java` | Immutable room/question/result snapshots and supporting data records. |
| `RoomKeys.java` | Calculates the stable room key and Kafka partition key from the four group IDs. |
| `SessionBus.java` | Contract for room-event subscriptions and publication between pods. |
| `RedisSessionBus.java` | Redis Pub/Sub implementation; subscribes while the pod has sockets in a room. |
| `Results.java` | Constructs the common result payloads for choice, text, and word-cloud questions. |

### `presence`

| File | Purpose |
|---|---|
| `PodPresence.java` | Contract for pod heartbeats, socket ownership, dead-pod cleanup, and paused-room timeout tracking. |
| `RedisPodPresence.java` | Redis implementation; records pod/socket presence and claims stale entries once for cleanup. |

### `events`

| File | Purpose |
|---|---|
| `RoomEvents.java` | Builds question-response/end records and manages the ordered Redis outbox and retry loop. |
| `EventSender.java` | Contract for sending a serialized event to its destination. |
| `KafkaEventSender.java` | Sends to Kafka on a bounded-elastic scheduler, away from Netty I/O threads. |
| `LogEventSender.java` | Local/no-Kafka alternative; logs events and does not persist them to reports. |

### `stats` and `common`

| File | Purpose |
|---|---|
| `Stats.java` | Tracks connection/frame/fan-out/resource metrics and supplies the `/stats` snapshot. |
| `StatsController.java` | Exposes `/stats` and `/stats/gc`. |
| `RtsError.java` | Carries protocol error codes/messages that are mapped to request-result frames. |

These are not redundant layers: interfaces such as `SessionStore`, `SessionBus`, `PodPresence`, `SessionAccess`, and
`EventSender` define boundaries; their Redis/Cassandra/Kafka implementations provide the configured behavior behind
those boundaries.

## Scenarios covered by the WebSocket tests

| Test | Main scenarios |
|---|---|
| `SurveyFlowTest.fullSurvey` | Exercises waiting → start → question push → answer → stop → show results → reveal → end. Also checks invalid option IDs, duplicate answers, participant-side permission rejection, push delivery, reconnect state, and coordinator drop/recovery. |
| `SurveyFlowTest.appHeartbeatIsAnsweredWithPongByLearnerAndPc` | Confirms both participant and coordinator sockets receive `PONG` for application `PING`. |
| `SurveyFlowTest.pausedSurveyEndsWhenPcDoesNotReturn` | Confirms the last PC socket loss pauses the room and the configured wait ends it with `COORDINATOR_TIMEOUT`. |
| `SurveyFlowTest.learnerBackAfterDropSeesResultsAndAnswerShownWhileAway` | Confirms a reconnecting learner and coordinator recover current question/results state, including results and answer revealed during the disconnect. |
| `SurveyFlowTest.pcBackAfterDropSeesLearnersAndTextAnswersOfTheCurrentQuestion` | Confirms the coordinator snapshot restores joined/connected learner status and current text answers, while participants do not see the roster or other answers. |
| `SurveyFlowTest.learnerNotShownBeforeResultsOrReveal` | Confirms learners do not receive results or correct IDs before the coordinator exposes them. |
| `SurveyFlowTest.closingOneOfTwoTabsIsNotALeave` | Confirms one of a learner's two sockets closing does not emit `PARTICIPANT_LEFT`; closing the last one does. |
| `RoomRulesTest.lobbyUntilStartAndAnEndedRoomNeverStartsAgain` | Confirms the room remains `WAITING` until explicit start, rejects question pushes in the lobby, and refuses reconnect/start on an ended room. |
| `RoomRulesTest.oneAnswerPerQuestionAcrossPushesAndEventsGoToKafkaInOrder` | Confirms one answer per question across repeated pushes, graded response content, and question-response-before-session-end Kafka ordering. |
| `RoomRulesTest.timerStopFromThePcScreenFirstStopWinsAndLateAnswersAreRefused` | Confirms the service does not auto-close a timer, accepts within grace, refuses late answers, and processes only the first PC timer stop. |
| `RoomRulesTest.stageViewIsReadOnlyAndIsNotAPc` | Confirms Stage View rejects coordinator controls, accepts heartbeat, and does not prevent the room from pausing when the actual PC disconnects. |
| `RoomRulesTest.kafkaDownEventsWaitInRedisAndArriveLaterInOrder` | Simulates Kafka unavailable, verifies events remain queued, then verifies question response and end events are retried in order. |
| `RoomRulesTest.questionValidation` | Checks invalid question shapes, option/correct-answer rules, word-cloud limits, normalization, and accepted valid input. |
| `ValidatePassTest.roomKeyIsTheDocumentedHash` | Verifies stable room-key output and different keys for different batch IDs. |
| `ValidatePassTest.learnersWaitForLaunchAndOnlyCoordinatorsLaunch` | Checks role/action/view authorization, live marker, validate response, and HTTP error mapping. |
| `ValidatePassTest.identityAndRoomComeOnlyFromThePassWhichIsSingleUse` | Confirms the pass binds user/role/room, query parameters cannot override them, and missing, made-up, or reused passes close with 4401. |
| `ValidatePassTest.anEndedRoomRefusesNewPasses` | Confirms validate refuses both learners and coordinators after the room ends. |
| `PcJoinTest.pcJoinCreatesSessionAndCapIs200` | Covers optional start-on-PC-join, duplicate start behavior, 200 distinct participants, cap rejection, same-user second tab, and independent room caps. |
| `RedisTwoPodsTest.sessionAcrossPodsSurvivesLosingAPod` | Places PC and learners across two pods; checks cross-pod events/counts, shared cap/answers, pod shutdown, reconnect state, and results retained from the lost pod. |
| `RedisPodCrashTest.learnersOfACrashedPodAreReportedLost` | Confirms stale pod socket cleanup emits a lost participant event and claims the dead pod record. |
| `RedisPodCrashTest.learnerAlreadyBackOnAnotherPodIsNotReportedLost` | Confirms a participant who reconnected elsewhere is not falsely marked disconnected when the old pod is cleaned up. |
| `RedisPodCrashTest.pcOnACrashedPodPausesTheSurveyThenItEnds` | Confirms cleanup of a crashed PC socket pauses the room and the wait timeout ends it. |
| `RedisPodCrashTest.pausedSurveyEndsEvenWhenThePodHoldingItsTimerIsGone` | Confirms shared paused-room tracking lets a healthy pod end a timed-out room after the original pod disappears. |
| `RedisKeyLifetimeTest.everyKeyOfAnEndedSurveyGoesWithinAnHour` | Checks ended-room key retention, including the longer retention for data an unacknowledged Kafka outbox may still need. |

Tests requiring Redis are skipped when Redis is unavailable. The integration tests use real WebSocket connections
and Redis-backed state; the two-pod and crash tests exercise behavior beyond a single in-memory connection.
