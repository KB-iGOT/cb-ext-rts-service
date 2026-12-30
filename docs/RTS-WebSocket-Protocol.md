# RTS WebSocket protocol

This reference describes the protocol implemented by `cb-ext-rts-service` as of 2026-12-03. For the end-to-end
architecture, source-file responsibilities, and test coverage, see
[RTS-WebSocket-Flow.md](RTS-WebSocket-Flow.md).

## 1. Overview and endpoints

The Real-Time Survey (RTS) service connects a Program Coordinator (PC) with participants in one survey room. The PC
controls the session and questions; participants receive questions and submit answers. Room state is shared in
Redis, so sockets on different service pods participate in the same room.

| Purpose | Endpoint |
|---|---|
| Validate caller and obtain a join pass | `POST /rtsapi/v1/program/{programId}/batch/{batchId}/session/{sessionId}/groups/{groupId}/validate` |
| Open the WebSocket (default path) | `GET /ws?pass=<single-use-pass>` |

Public paths may be rewritten by the proxy in front of the service. The actual WebSocket path is configurable with
`rts.ws.path`; the validate path is the controller route shown above.

### 1.1 Validation and join pass

Call validate before every connection and reconnection:

```http
POST /rtsapi/v1/program/do_P1/batch/B1/session/S1/groups/grp_A/validate
x-authenticated-user-token: <token>
Content-Type: application/json

{
  "request": {
    "action": "LAUNCH",
    "view": "DECK"
  }
}
```

`action` is `LAUNCH` or `JOIN` (default `JOIN`); `view` is `DECK` or `STAGE` (default `DECK`). The identity comes
from the token, not from caller-provided user ID, name, or role. The token can be supplied in
`x-authenticated-user-token` or `Authorization`. The role follows who the caller is: a coordinator
of the program gets `COORDINATOR`, anyone else `PARTICIPANT`. The learner portal sends `"joinAs": "PARTICIPANT"`
(JOIN only; otherwise 400) so that a coordinator who is also enrolled in the batch takes part as a learner: the
learner checks apply (enrolled, run LIVE, code when sent) and the pass is `PARTICIPANT` / `DECK`.

The successful response uses the platform envelope. Its `result` contains:

```json
{
  "pass": "<opaque-single-use-value>",
  "expiresIn": 60,
  "wsUrl": "/rts/ws",
  "role": "COORDINATOR",
  "view": "DECK",
  "liveStatus": "LIVE",
  "launchedOn": "2026-12-03T05:57:00Z",
  "userName": "Meena",
  "roomKey": "exki63C8tZ8jB0scey4PRZ"
}
```

The pass stores the caller's user ID/name, role, view, program/batch/session/group IDs, and room key. It is
short-lived (`rts.auth.pass-ttl`, 60 seconds by default) and removed when first consumed. Reconnects require a new
validate request and pass.

The token is always a Keycloak RS256 access token, verified with the realm key (`/keys/` folder, public key or JWKS
URL) and the issuer settings; unsigned or otherwise unverifiable tokens get 401.

### 1.2 Current access implementation and error responses

`SessionAccess` is the authorization boundary, implemented by `CassandraSessionAccess`: coordinators of the program
(cb-ext), rights on the batch, the batch running today, the group placed on this batch session, enrolment and the
join code. LAUNCH sets the batch session LIVE once in `rts_session_link`; a learner needs it LIVE. This is separate
from the WebSocket room transition performed by `START_SESSION`.

Validation errors are returned in the platform envelope with these status mappings:

| HTTP | Error codes |
|---|---|
| 400 | Invalid IDs/action/view or other invalid request (`RTS_INVALID_REQUEST`) |
| 401 | `RTS_UNAUTHORIZED` |
| 403 | `RTS_FORBIDDEN`, `RTS_NOT_ENROLLED` |
| 404 | `RTS_NOT_FOUND` |
| 409 | `RTS_SESSION_NOT_LIVE`, `RTS_RUN_ENDED`, `RTS_BATCH_CLOSED` |
| 503 | `RTS_TRY_AGAIN` |

`RTS_INVALID_CODE` (400, wrong join code), `RTS_BATCH_NOT_STARTED` (409) and `RTS_GROUP_DELETED` (409) are also
returned by these checks.

### 1.3 Refused sockets

Any web page (portal, CBP, the app's WebView) may open the socket: there is no origin check, because a socket does
nothing without a pass and sockets never use cookies. After the upgrade, a missing/invalid/used/expired pass gets an
`ERROR` frame and close code 4401.

## 2. Room and identifier model

| Identifier | Meaning |
|---|---|
| `programId`, `batchId`, `sessionId`, `groupId` | The hierarchy IDs supplied to validate and carried in a pass. |
| `roomKey` | First 22 characters of base64url(SHA-256(`programId|batchId|sessionId|groupId`)); shared Redis identity. |
| `roomId` | The room key, included in protocol frames for clients. It is not a new random ID per run. |
| `pushId` | `P-1`, `P-2`, ... for each push within a room. Send it with answer and coordinator control requests. |
| `questionId` | Question-bank ID supplied by the coordinator. Answer uniqueness and response events are tracked by question ID. |
| `requestId` | Optional client-selected request correlation value echoed in the result. |

An ended room cannot be restarted with the same room key. A new group ID produces a new room key for a new run.

## 3. Frame format

The service accepts UTF-8 JSON text messages up to `rts.ws.max-frame-payload` (65,536 bytes by default). Binary
frames are ignored. Requests from one socket are processed in receive order.

### 3.1 Client request

```json
{
  "event": "PUSH_QUESTION",
  "requestId": "pc-17",
  "data": {}
}
```

`event` is required. `requestId` is optional but recommended. `data` depends on the event.

### 3.2 Request result

The event is `<REQUEST>_RESULT`. For example:

```json
{
  "event": "PUSH_QUESTION_RESULT",
  "requestId": "pc-17",
  "roomId": "exki63C8tZ8jB0scey4PRZ",
  "ts": 1796297220000,
  "status": "OK",
  "data": {
    "pushId": "P-1",
    "questionId": "Q-101",
    "pushSeq": 1,
    "endsAt": 1796297250000
  }
}
```

`ts` is the server time in epoch milliseconds. For normal requests, `status` is `OK` or `ERROR`. For
`SUBMIT_ANSWER`, it is `RECORDED` or `NOT_RECORDED`. Failed results contain `error: {code, message}`. The submit
result's `data` contains the `pushId`.

### 3.3 Server event and protocol error

Unsolicited/broadcast events use this envelope:

```json
{
  "event": "QUESTION_PUSHED",
  "roomId": "exki63C8tZ8jB0scey4PRZ",
  "ts": 1796297220000,
  "data": {}
}
```

Invalid JSON and unknown events use `ERROR`, rather than a request-result event:

```json
{
  "event": "ERROR",
  "requestId": "client-1",
  "ts": 1796297220000,
  "error": {
    "code": "BAD_MESSAGE",
    "message": "Unknown event 'FOO'"
  }
}
```

## 4. Room lifecycle

| State | Meaning |
|---|---|
| `WAITING` | Lobby; participants can connect before the PC starts the survey. |
| `LIVE` | A coordinator can push questions and participants can answer while answers are open. |
| `PAUSED` | The last coordinator `DECK` socket was unexpectedly lost; new answers are refused until a coordinator returns. |
| `ENDED` | Terminal state for this room key. Sockets receive `SESSION_ENDED` and close. |

Default `rts.room.start-on-pc-join=false` means the PC must send `START_SESSION`. If enabled, a coordinator's first
connection starts a non-running room. A coordinator reconnect to a paused room resumes it automatically. If the
coordinator does not return within `rts.room.pc-wait-timeout`, the session ends with reason
`COORDINATOR_TIMEOUT`. `STAGE` connections are read-only and do not count as coordinator control sockets.

## 5. Client-to-server requests

| Request | Allowed sender | Purpose |
|---|---|---|
| `PING` | Coordinator or participant | Application heartbeat; responds with `PONG`. |
| `START_SESSION` | Coordinator | Start a `WAITING` room. |
| `PUSH_QUESTION` | Coordinator | Store and broadcast a new question. |
| `STOP_ANSWERS` | Coordinator | Close the current question's answers. |
| `RESUME_ANSWERS` | Coordinator | Reopen answers for the current push. |
| `SHOW_RESULTS` | Coordinator | Mark results shown and broadcast them. |
| `HIDE_RESULTS` | Coordinator | Mark results not shown again and tell everyone to take them off the screen. |
| `REVEAL_ANSWER` | Coordinator | Reveal correct option IDs for a graded question, or the answers (without names) of an open-ended question. |
| `END_SESSION` | Coordinator | End the room. |
| `SUBMIT_ANSWER` | Participant | Submit one answer for the current question. |
| `LEAVE` | Coordinator or participant | Cleanly close this socket; last coordinator control socket leaving ends the room. |

A participant sending a coordinator-only request, or a coordinator submitting an answer, receives a `FORBIDDEN`
result. A `STAGE` connection may send only `PING` and `LEAVE`.

### 5.1 `START_SESSION`

```json
{"event":"START_SESSION","requestId":"pc-1"}
```

Successful result data: `roomId`, `status: "LIVE"`, and `created`. `created` is false if the room was already
running. A newly started room broadcasts `SESSION_STARTED` to everyone (learners, every coordinator's Deck and
Stage View). An ended room cannot be started again.

### 5.2 `PUSH_QUESTION`

```json
{
  "event": "PUSH_QUESTION",
  "requestId": "pc-2",
  "data": {
    "timerSec": 30,
    "question": {
      "questionId": "Q-101",
      "type": "SINGLE",
      "mode": "GRADED",
      "text": "Choose one answer",
      "options": [
        {"id": "o1", "text": "First", "imageUrl": null},
        {"id": "o2", "text": "Second", "imageUrl": null}
      ],
      "correctOptionIds": ["o2"]
    }
  }
}
```

`questionId` may be supplied in `data` instead of `question.questionId`. The question is snapshotted for the push;
the current protocol fields are:

| Field | Rules |
|---|---|
| `type` | `SINGLE`, `MULTI`, `TEXT`, or `WORD_CLOUD`. |
| `text` | Required and non-blank. |
| `options` | For `SINGLE`/`MULTI`: 2–20 objects with unique non-blank `id` and either non-blank `text` or `imageUrl`. |
| `mode` | Effective mode is derived from correct IDs: with IDs the question is `GRADED`, without them it is `POLL`. If supplied as `POLL` or `GRADED`, it must agree with the IDs. |
| `correctOptionIds` | Choice questions only; IDs must refer to options. `SINGLE` has exactly one correct ID. Never sent to participants before reveal. |
| `maxChars` | `TEXT`: 1–300; `WORD_CLOUD`: 1–20 characters per word. Defaults are 300 and 20 respectively, then capped by `rts.room.max-text-chars`. |
| `timerSec` | Optional. A positive value sets `endsAt`; zero/omitted means no deadline. The server does not run a timer. |

Only a `LIVE` room accepts pushes. Invalid question input returns `BAD_MESSAGE`. A new push closes any open prior
question and sends `ANSWERS_STOPPED` to everyone with reason `NEXT_QUESTION`. The result includes `pushId`,
`questionId`, `pushSeq`, and `endsAt`.

After the result, `QUESTION_PUSHED` is sent to participants and Stage View with the learner-safe question shape
(no `correctOptionIds`; Stage View may be on a projector), and to every coordinator's Deck with the coordinator shape
(as `currentPush`: plus `correctOptionIds`, `resultsShown`, `answerRevealed`), so a co-trainer's Deck follows the
question another coordinator pushed. The pushing PC gets it too, with the same `pushId` as its result. A
`PUSH_DELIVERY` report is scheduled after `rts.room.delivery-report-delay` (2 seconds by default).

### 5.3 `STOP_ANSWERS` and `RESUME_ANSWERS`

```json
{"event":"STOP_ANSWERS","requestId":"pc-3","data":{"pushId":"P-1","reason":"BY_COORDINATOR"}}
```

`reason` may be `BY_COORDINATOR` or `TIMER`; omitted/other values use `BY_COORDINATOR`. The result contains
`pushId` and the number of recorded answers. The first close wins across pods, broadcasts `ANSWERS_STOPPED`, and
queues the question response event. A later stop for an already closed question has no second close effect.

```json
{"event":"RESUME_ANSWERS","requestId":"pc-4","data":{"pushId":"P-1","timerSec":15}}
```

Reopens answers on the current push. A positive `timerSec` sets a new `endsAt`; otherwise `endsAt` is absent/null.
The service responds with `RESUME_ANSWERS_RESULT` and broadcasts `ANSWERS_RESUMED`.

### 5.4 `SHOW_RESULTS`, `HIDE_RESULTS` and `REVEAL_ANSWER`

```json
{"event":"SHOW_RESULTS","requestId":"pc-5","data":{"pushId":"P-1"}}
{"event":"HIDE_RESULTS","requestId":"pc-8","data":{"pushId":"P-1"}}
{"event":"REVEAL_ANSWER","requestId":"pc-6","data":{"pushId":"P-1"}}
```

All require the current push ID. `SHOW_RESULTS` broadcasts `RESULTS_SHOWN` with its result data. `HIDE_RESULTS`
(the PC's "Show live results on learners' device" switched off) marks them not shown again, also in the question
history, and broadcasts `RESULTS_HIDDEN {pushId}`: learners take the results off the screen, and a socket that
(re)connects gets `resultsShown: false` and no `results`. `SHOW_RESULTS` shows them again. Hiding does not undo a
reveal: `ANSWER_REVEALED` already sent stays.
`REVEAL_ANSWER` also requires a live room and a graded or open-ended question. Graded: it broadcasts
`ANSWER_REVEALED` with `pushId` and `correctOptionIds`. Open-ended: it broadcasts `ANSWER_REVEALED` with `pushId`
and `answers: [{text}]`, every answer so far, oldest first, without the learners' names. Once revealed, the
open-ended results carry the same `answers` too, whichever the PC does first: `SHOW_RESULTS` after the reveal sends
them in `RESULTS_SHOWN`, and a reveal after `SHOW_RESULTS` sends `RESULTS_SHOWN` again with them. A learner who
reconnects afterwards gets them as `currentPush.answers` and, once shown, in `currentPush.results`. Polls and word
clouds return `NOT_GRADED`.

### 5.5 `END_SESSION`

```json
{"event":"END_SESSION","requestId":"pc-7"}
```

The result reports `roomId`, the number of question pushes, and current connected participant count. The current
open question is closed first. `SESSION_ENDED` is broadcast, all room sockets are finished, and the room-ended Kafka
event is queued after its question event. Coordinator end reason is `ENDED_BY_COORDINATOR`.

### 5.6 `SUBMIT_ANSWER`

One answer is allowed per participant per question ID, including across repeat pushes and reconnects. Answers use
option IDs, not indexes:

```json
{"event":"SUBMIT_ANSWER","requestId":"u7-4","data":{"pushId":"P-1","choice":["o2"]}}
```

| Question type | `data` fields | Validation |
|---|---|---|
| `SINGLE` | `pushId`, `choice: ["o2"]` | Exactly one known option ID. |
| `MULTI` | `pushId`, `choice: ["o1","o2"]` | One or more distinct known option IDs. |
| `TEXT` | `pushId`, `text: "..."` | Trimmed, non-empty, within question `maxChars`. |
| `WORD_CLOUD` | `pushId`, `words: ["growth","learning"]` | 1–3 words, each within question `maxChars`; kept as typed (outer spaces removed, inner runs of spaces made one). |

A successful result has `status: "RECORDED"`. A failed submit has `status: "NOT_RECORDED"` and one of:

| Code | Meaning |
|---|---|
| `INVALID_ANSWER` | Missing push ID or answer doesn't match the question type/rules. |
| `NO_ACTIVE_QUESTION` | The room has no current question. |
| `NOT_CURRENT_QUESTION` | The supplied push ID is not current. |
| `ALREADY_ANSWERED` | This learner already answered this question ID. |
| `ANSWERS_STOPPED` | Answers are closed, the room is not `LIVE`, or the deadline plus grace period passed. |

For graded choice questions, correctness is an exact match of the selected option-ID set and the correct-ID set.
Text and word-cloud responses are not graded. Recorded text answers are also sent to coordinators through
`LIVE_TEXT_ANSWERS`. Every recorded answer is sent to the coordinator's controls as `ANSWER_RECEIVED`.

### 5.7 `LEAVE` and `PING`

```json
{"event":"LEAVE","requestId":"u-9"}
{"event":"PING","requestId":"u-10"}
```

`LEAVE` returns `LEAVE_RESULT` and closes the socket normally. A participant's clean leave does not produce
`PARTICIPANT_LEFT`. If the last coordinator `DECK` socket leaves, the room ends with reason
`COORDINATOR_LEFT`. `STAGE` leave does not end or pause the room.

`PING` returns `PONG` (and includes the supplied request ID in its data when present). In addition, the server sends
WebSocket ping control frames on its configured interval; browser clients respond with pong automatically.

## 6. Server-to-client events

| Event | Audience | When / purpose |
|---|---|---|
| `SESSION_STATE` | New socket | Initial room snapshot after each connect/reconnect. |
| `PONG` | Requesting socket | Response to app-level `PING`. |
| `SESSION_STARTED` | All | Room newly entered `LIVE`. |
| `PARTICIPANT_JOINED` | Coordinators | A participant socket joined; also occurs while in the lobby. |
| `PARTICIPANT_LEFT` | Coordinators | Participant's last unexpected socket left; not sent for clean leave or if another socket remains. |
| `QUESTION_PUSHED` | All | Coordinator pushed the current question. Learners and Stage View: correct IDs omitted; coordinators' Decks: coordinator shape with `correctOptionIds`. |
| `PUSH_DELIVERY` | Coordinators | Delayed count of successful/failed socket writes for a push. |
| `LIVE_STATS` | Coordinators | Changed connected/delivered/failed/answered counts while a live question exists. |
| `LIVE_RESULTS` | Coordinators | Results accompanying changed live stats while answers are open. |
| `LIVE_TEXT_ANSWERS` | Coordinators | A text answer was recorded. |
| `ANSWER_RECEIVED` | Coordinators (controls only, not Stage View) | A learner's answer was recorded (any question type): `{pushId, questionId, userId, name, answeredOn}` (epoch ms), plus the answer for the PC's "Who responded" panel. Choice questions: `choice` (option IDs), `choiceLabels` (their letters, as chosen) and `isCorrect` (graded; null for polls); the UI adds the learner to the Correct or Incorrect group (graded multiple choice) or to the group of each chosen option (other choice questions). Word cloud: `words`. Open-ended: nothing more (the text comes in `LIVE_TEXT_ANSWERS`). |
| `ANSWERS_STOPPED` | Everyone | Answers closed by coordinator, timer signal, or next question. |
| `ANSWERS_RESUMED` | Everyone | Current push answers reopened. |
| `RESULTS_SHOWN` | Everyone | Coordinator exposed results. |
| `RESULTS_HIDDEN` | Everyone | Coordinator hid the results again: `{pushId}`. |
| `ANSWER_REVEALED` | Everyone | Coordinator exposed correct option IDs (graded) or the answers without names (open-ended). |
| `COORDINATOR_AWAY` | Participants | Last coordinator control socket lost; room paused. |
| `COORDINATOR_BACK` | Participants | Coordinator reconnect resumed the paused room. |
| `SESSION_ENDED` | Everyone | Room ended; sockets are then closed. |
| `ERROR` | One socket | Invalid protocol frame or connection-level rejection. |

`PARTICIPANT_JOINED.data` includes `userId`, `name`, `pod`, and distinct connected-participant count. `PARTICIPANT_LEFT`
includes `userId`, `name`, `reason`, and connected count; unexpected loss uses `CONNECTION_LOST`.
`COORDINATOR_AWAY.data.waitSec` reports the configured wait when positive. `SESSION_ENDED.data.reason` is one of
`ENDED_BY_COORDINATOR`, `COORDINATOR_LEFT`, or `COORDINATOR_TIMEOUT`.

### 6.1 `SESSION_STATE`

This is the first protocol frame for a successful join. It is a point-in-time snapshot, not an event replay:

```json
{
  "event": "SESSION_STATE",
  "roomId": "exki63C8tZ8jB0scey4PRZ",
  "ts": 1796297220000,
  "data": {
    "status": "LIVE",
    "role": "PARTICIPANT",
    "view": "DECK",
    "programId": "do_P1",
    "batchId": "B1",
    "sessionId": "S1",
    "groupId": "grp_A",
    "roomKey": "exki63C8tZ8jB0scey4PRZ",
    "roomId": "exki63C8tZ8jB0scey4PRZ",
    "pod": "rts-pod-1",
    "connected": 143,
    "currentPush": {
      "pushId": "P-1",
      "questionId": "Q-101",
      "type": "SINGLE",
      "mode": "GRADED",
      "text": "Choose one answer",
      "options": [{"id":"o1","text":"First","imageUrl":null},{"id":"o2","text":"Second","imageUrl":null}],
      "answersOpen": true,
      "endsAt": 1796297250000,
      "resultsShown": false,
      "answerRevealed": false
    },
    "myAnswer": {"status":"RECORDED"}
  }
}
```

`currentPush` is null/absent if there is no current question. The coordinator's current push includes
`correctOptionIds`, `resultsShown`, and `answerRevealed`; for a text question it also includes `textAnswers`. On the
coordinator's controls (not Stage View) it also includes who answered the current question so far (the same fields as
the `ANSWER_RECEIVED` events):

- Graded multiple choice: `responderGroups: [{outcome: "CORRECT", count, respondents}, {outcome: "INCORRECT", count,
  respondents}]`, both also when empty.
- Other choice questions (single choice, graded or poll; multiple choice poll): `responderGroups`, one group per
  option in the question's order, also when nobody chose it: `{optionId, label, text, correct, count, respondents}`;
  `correct` is true/false when graded, null for a poll. A learner of a multiple choice poll is in the group of each
  option they chose.
- Graded (single and multiple choice): also `correctLabels`, the correct options' letters (e.g. `["A","B"]`).
- In both, `respondents` are `[{userId, name, answeredOn, choice, choiceLabels, isCorrect}]`, oldest first:
  `choice` the option IDs and `choiceLabels` their letters (A, B, …), in the order the learner chose them;
  `isCorrect` null for a poll.
- Word cloud and open-ended: `responders: [{userId, name, answeredOn, words?}]`, oldest first.

A
participant receives `resultsShown`/`answerRevealed` flags, result data only if results were shown, and correct IDs
only if the answer was revealed. `myAnswer` is present when that participant answered the current question.
Coordinators also receive `participants: [{userId, name, connected}]`.

Coordinators also receive `questions`: every question pushed in the room so far, oldest push first, so a page that
was refreshed (or a PC who reconnects) can show again which questions were asked and their results:

```json
"questions": [
  { "questionId": "Q-100", "type": "SINGLE", "mode": "GRADED", "status": "CLOSED", "pushSeq": 1,
    "pushedOn": 1796297100000, "lastPushId": "P-1", "answeredCount": 78,
    "resultsShown": true, "answerRevealed": true,
    "results": { "pushId": "P-1", "total": 78, "counts": { "o1": 12, "o2": 66 } } },
  { "questionId": "Q-101", "type": "SINGLE", "mode": "GRADED", "status": "OPEN", "pushSeq": 1,
    "pushedOn": 1796297220000, "lastPushId": "P-2", "answeredCount": 0,
    "resultsShown": false, "answerRevealed": false,
    "results": { "pushId": "P-2", "total": 0, "counts": { "o1": 0, "o2": 0 } } }
]
```

`status` is `OPEN` (answers still accepted) or `CLOSED`. `pushSeq` counts pushes of the question (2+ after Prev);
`lastPushId`, `resultsShown`, `answerRevealed` and `results` are of its latest push, and `results` has the shape of
section 6.2 for its type. `answeredCount` counts learners who answered the question in any push. The list is empty
before the first push; participants never receive it.

`connected` counts distinct connected participants, not sockets. During `PAUSED`, treat the room status as
authoritative and disable answer submission even if the current question's `answersOpen` flag is still true.

### 6.2 Result payload shapes

`RESULTS_SHOWN`, `LIVE_RESULTS`, and `currentPush.results` use these shapes:

| Type | Payload data |
|---|---|
| `SINGLE` / `MULTI` | `{"pushId":"P-1","total":143,"counts":{"o1":12,"o2":98}}` |
| `WORD_CLOUD` | `{"pushId":"P-2","total":120,"top":[["Growth",41],["learning",33]]}` (at most 30 top words). Counted as in the reports: case and extra spaces ignored, each word once per learner, shown as first written ("Growth", "growth" and " GROWTH " are one word, shown as "Growth" if that came first). |
| `TEXT` | `{"pushId":"P-3","total":88}`; individual text values are delivered separately to coordinators. Once the PC revealed the question, `RESULTS_SHOWN` and `currentPush.results` also carry `"answers":[{"text":"Listen first"}]` (oldest first, without names). |

Choice counts are keyed by option ID. In a multi-choice question, the sum of option counts may exceed `total`.

## 7. Errors and close codes

### 7.1 Protocol and request errors

| Code | Context | Meaning / client action |
|---|---|---|
| `UNAUTHORIZED` | `ERROR`, then close 4401 | Missing, invalid, expired, or used pass; validate again for a new pass. |
| `PARTICIPANT_LIMIT_REACHED` | `ERROR`, then close 4429 | Distinct participant cap reached; do not retry automatically. |
| `BAD_MESSAGE` | `ERROR` or request result | Invalid JSON, unknown event, or invalid question. |
| `FORBIDDEN` | Request result | Sender role/view cannot perform this request. |
| `NOT_LIVE` | Request result | Operation requires a live room. |
| `NOT_CURRENT_QUESTION` | Request result | Push ID does not identify the current question. |
| `NOT_GRADED` | `REVEAL_ANSWER_RESULT` | Current question is a poll or word cloud: nothing to reveal. |
| `INVALID_ANSWER` | `SUBMIT_ANSWER_RESULT` | Invalid/missing answer data. |
| `NO_ACTIVE_QUESTION` | `SUBMIT_ANSWER_RESULT` | No question has been pushed. |
| `ALREADY_ANSWERED` | `SUBMIT_ANSWER_RESULT` | Learner already answered this question ID. |
| `ANSWERS_STOPPED` | `SUBMIT_ANSWER_RESULT` | Room/question/deadline does not permit this answer. |
| `TRY_AGAIN` | Request result or join failure | Temporary service/store failure; retry or reconnect with backoff. |

### 7.2 WebSocket close codes

| Code | Reason | Cause / action |
|---|---|---|
| 1000 | Normal | Explicit leave or room ended; do not reconnect automatically. |
| 1001 | Going away / connection lost | Pod shutdown or idle socket; reconnect with a new pass. |
| 1008 | `TOO_SLOW` | Outbound queue overflow; client was not reading quickly enough. |
| 1008 | Policy violation | Dev-mode connection omitted a usable room identifier. |
| 1011 | `TRY_AGAIN` | Join failed due to a temporary service problem; retry after a delay. |
| 4401 | `UNAUTHORIZED` | Pass is absent, invalid, expired, or already consumed; get a new pass. |
| 4429 | `PARTICIPANT_LIMIT_REACHED` | Participant cap reached; stop retrying. |
| 1006 | No close frame | Network/proxy disappeared; reconnect with backoff and a new pass. |

## 8. Current default limits and timing

Values below are the defaults in `src/main/resources/application.properties`; environment configuration can override
them.

| Setting | Default | Behavior |
|---|---:|---|
| `rts.ws.path` | `/ws` | WebSocket route. |
| `rts.ws.max-frame-payload` | 65,536 bytes | Maximum frame payload. |
| `rts.ws.ping-interval` | 20 seconds | Server WebSocket ping-control-frame interval. |
| `rts.ws.idle-timeout` | 50 seconds | Close if no inbound frame/pong is received. |
| `rts.ws.send-queue` | 256 frames | Bounded outbound queue per socket; overflow drops a slow socket. |
| `rts.room.max-participants` | 200 | Distinct participants per room; coordinator sockets are not counted. |
| `rts.room.start-on-pc-join` | `false` | Default room waits for `START_SESSION`. |
| `rts.room.pc-wait-timeout` | 5 minutes | End a paused room if the PC does not return. |
| `rts.room.live-stats-interval` | 1 second | Poll/update cadence for PC live stats. |
| `rts.room.delivery-report-delay` | 2 seconds | Delay before `PUSH_DELIVERY`. |
| `rts.room.max-text-chars` | 500 | Additional cap after question-specific limits. |
| `rts.room.late-answer-grace` | 2 seconds | Accept a submission briefly after `endsAt`. |
| `rts.auth.pass-ttl` | 60 seconds | Pass must be used before expiry. |
| `rts.room.ttl` | 12 hours | Normal live-room key retention. |
| `rts.room.ttl-after-end` | 1 hour | Most room-key retention after end; outbox data may be retained longer. |
| `rts.pod.heartbeat` / `dead-after` | 5 / 20 seconds | Heartbeat and stale-pod detection intervals. |

Question timers are client-driven. The PC screen should count down using `endsAt` and send `STOP_ANSWERS` with
`reason: "TIMER"` at zero. The server validates deadlines with the late-answer grace but does not autonomously close
the question.

## 9. Client reconnect guidance

1. On close, stop after 1000 or 4429. For unexpected network/service closes, retry with exponential backoff.
2. In pass mode, call validate again and use the fresh pass; never reuse the previous pass.
3. Rebuild the UI from the next connection's `SESSION_STATE`. Do not assume events sent during the disconnect will
   be replayed.
4. Use the supplied current `pushId`; disable answer input after `RECORDED`, `ALREADY_ANSWERED`, or
   `ANSWERS_STOPPED`.
5. Use server `ts` and `endsAt` for countdown/latency calculations rather than assuming client/server clocks match.

## 10. Persistence and multi-pod delivery

Room state and answer operations are shared through Redis. A pod stores only its local socket objects and outbound
queues. Each normal room event is published on that room's Redis Pub/Sub channel; every subscribed pod writes it to
matching local sockets. Pub/Sub is not an event log: reconnecting clients get a current snapshot from Redis, not a
replay of old events.

Question response and session end records use a Redis outbox before Kafka delivery. A per-room lock and ordered
pending queue prevent a later event from overtaking an earlier unacknowledged one. Kafka consumers should tolerate
duplicate sends during retries and use the stable event IDs/keys for idempotent persistence. With
`rts.kafka.enabled=false`, events are logged and do not reach downstream reports.

For the detailed per-class responsibilities and test scenarios, see
[RTS-WebSocket-Flow.md](RTS-WebSocket-Flow.md).
