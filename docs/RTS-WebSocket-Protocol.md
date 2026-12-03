# RTS Service: WebSocket Protocol

**Service:** cb-ext-rts-service (Real-Time Survey)
**Branch:** `4.8.42.0-KB-16122`
**Scope:** how a client connects to the RTS WebSocket and every message exchanged over it. The REST join call is described only as far as it is needed to open the socket.

---

## 1. Overview

A survey session has one **Program Coordinator (PC)** and up to **200 participants** (learners). Everyone opens one WebSocket to the service:

- The **PC** pushes questions, stops and resumes answers, shows results, reveals the correct answer and ends the session.
- **Participants** receive each question and submit one answer per question.
- The **service** keeps all session state in **Redis**, so any pod can serve any socket. Redis Pub/Sub carries each event to every pod that holds a socket of that session.

![RTS system overview](images/rts-overview.png)

---

## 2. Endpoints

| Purpose | Inside the cluster (service) | Public (through nginx, dev) |
|---|---|---|
| Get a join pass (REST) | `POST /rts/v1/join` | `POST https://portal.dev.karmayogibharat.net/rts/rts/v1/join` |
| Open the WebSocket | `GET /ws?pass=<pass>` (upgrade) | `wss://portal.dev.karmayogibharat.net/rts/ws?pass=<pass>` |
| Client auth settings | `GET /auth-config` | `https://portal.dev.karmayogibharat.net/rts/auth-config` |

nginx strips the first `/rts` before forwarding (`/rts/ws` → `/ws`, `/rts/rts/v1/join` → `/rts/v1/join`).

---

## 3. Connecting

### 3.1 Sequence

![Connecting to the RTS WebSocket](images/rts-connect-sequence.png)

### 3.2 Step 1: join pass (REST)

**Request**
```http
POST /rts/v1/join
Authorization: Bearer <access token>
Content-Type: application/json

{"rtsCode": "DEMO1"}
```
- `rtsCode`: 1–64 characters, letters, digits, `-` or `_`.
- The body carries **only** the survey code. User id, name and role come from the token.

**Response 200**
```json
{
  "pass": "q3Z8…",            // single-use, valid 60 s
  "path": "/ws",
  "expiresAt": 1794468268786,
  "userId": "1234-abcd",
  "name": "Asha",
  "rtsCode": "DEMO1",
  "role": "COORDINATOR"        // or "PARTICIPANT"
}
```

**Errors**

| HTTP | `error.code` | Meaning |
|---|---|---|
| 401 | `UNAUTHENTICATED` | no token, or the token is invalid or expired |
| 403 | `NOT_ENROLLED` | the user isn't on this survey's roster |
| 404 | `RTS_NOT_ENABLED` | no such survey |
| 404 | `NOT_ENABLED` | join passes are switched off (`rts.auth.mode=dev`) |
| 400 | `BAD_REQUEST` | `rtsCode` missing or invalid |

Error body: `{"error":{"code":"…","message":"…"}}`

**How the role is decided**
- The token's roles are read from `rts.auth.jwt.role-claim` (default `realm_access.roles`).
- A user with a role in `rts.auth.jwt.coordinator-roles` (default `PROGRAM_COORDINATOR`) **and** listed as the survey's PC gets `COORDINATOR`.
- Everyone else who may join gets `PARTICIPANT`.
- In dev demo mode (`rts.auth.dev-claim-coordinator=true`), the first PC to join an unknown code claims it, and any learner may join.

**Identity modes** (`rts.auth.identity`)
- `jwt`: a Keycloak access token, checked offline (RS256 with the realm key, `iss`, `exp`).
- `demo` (dev only): an unsigned token (`alg: none`) with `sub`, `name` and the roles. Nothing is verified.

`GET /auth-config` tells the client which mode is active:
```json
{"mode":"pass","identity":"demo","roleClaim":"realm_access.roles","coordinatorRole":"PROGRAM_COORDINATOR"}
```

### 3.3 Step 2: open the WebSocket

```
wss://<host>/rts/ws?pass=<pass>
```
- The pass is **used up** on the first attempt. **Every connection, including every reconnect, needs a new pass.**
- **Origin check:** if `rts.auth.allowed-origins` is set, a handshake whose `Origin` header isn't in the list is refused **before the upgrade** with HTTP **403** `{"error":{"code":"ORIGIN_NOT_ALLOWED"}}`. On dev the list is `https://portal.dev.karmayogibharat.net`. Clients that send no `Origin` (scripts) aren't checked.
- **Bad pass** (missing, unknown, used or expired): the server sends `ERROR UNAUTHORIZED`, then closes with **4401**. The client should get a new pass and reconnect.
- **Session full** (more than 200 participants): `ERROR PARTICIPANT_LIMIT_REACHED`, then close **4429**.

### 3.4 Dev / load-test mode (no passes)

With `rts.auth.mode=dev` (local and load-test environments only), the identity is taken from the URL with no checks:
```
/ws?rtsCode=DEMO1&userId=asha&role=PARTICIPANT&name=Asha
```
`role` is `COORDINATOR` or `PARTICIPANT`. **Never enable this where real users connect.**

---

## 4. Message format

All messages are **UTF-8 JSON text frames**, at most **65,536 bytes** per frame. Binary frames are ignored.

### 4.1 Client → server: request
```json
{
  "event": "PUSH_QUESTION",
  "requestId": "pc-17",
  "data": { }
}
```

| Field | Required | Notes |
|---|---|---|
| `event` | yes | one of the requests in §6 |
| `requestId` | recommended | any string chosen by the client; echoed in the reply so the client can match it |
| `data` | depends on the request | an object |

### 4.2 Server → client: reply to a request
The event name is `<REQUEST>_RESULT`.
```json
{
  "event": "PUSH_QUESTION_RESULT",
  "requestId": "pc-17",
  "roomId": "R-1a2b3c4d",
  "ts": 1794468268786,
  "status": "OK",
  "data": { "pushId": "P-3", "questionId": "Q-3", "endsAt": null }
}
```
- `status`:
  - `OK` or `ERROR` for every request except `SUBMIT_ANSWER`;
  - `RECORDED` or `NOT_RECORDED` for `SUBMIT_ANSWER`.
- If the status is `ERROR` or `NOT_RECORDED`, the reply has `"error": {"code": "…", "message": "…"}`.

### 4.3 Server → client: event (broadcast or unsolicited)
```json
{
  "event": "QUESTION_PUSHED",
  "roomId": "R-1a2b3c4d",
  "ts": 1794468268786,
  "data": { }
}
```
`ts` is the server time in epoch milliseconds. Clients use it for countdowns and latency.

### 4.4 Server → client: protocol error
For a frame that isn't a valid request (bad JSON, unknown event):
```json
{ "event": "ERROR", "requestId": "x-1", "ts": 1794468268786,
  "error": { "code": "BAD_MESSAGE", "message": "Unknown event 'FOO'" } }
```

### 4.5 Identifiers

| Id | Format | Scope |
|---|---|---|
| `rtsCode` | 1–64 `[A-Za-z0-9_-]` | the survey code people type in |
| `roomId` | `R-xxxxxxxx` | one **run** of the survey; a new one each time the survey starts |
| `pushId` | `P-1`, `P-2`, … | one pushed question within the run; **use it in every answer and control** |
| `questionId` | client-chosen | the question's id in the question bank, echoed back |

---

## 5. Session states

![Survey session states](images/rts-session-states.png)

| State | Meaning |
|---|---|
| `WAITING` | no run yet. Learners who connect before the PC wait here. |
| `LIVE` | running. The PC can push questions; learners can answer. |
| `PAUSED` | the PC's connection dropped; participants are told (`COORDINATOR_AWAY`). No new questions; answers are refused. |
| `ENDED` | the run is over. Everyone gets `SESSION_ENDED` and the socket is closed. A PC starting the same code again goes straight to `LIVE` with a new `roomId`. |

---

## 6. Client → server requests

| Request | Who | `data` | Reply |
|---|---|---|---|
| `START_SESSION` | PC | — | `START_SESSION_RESULT` |
| `PUSH_QUESTION` | PC | question (§6.2) | `PUSH_QUESTION_RESULT` |
| `STOP_ANSWERS` | PC | `pushId` | `STOP_ANSWERS_RESULT` |
| `RESUME_ANSWERS` | PC | `pushId`, `timerSec`? | `RESUME_ANSWERS_RESULT` |
| `SHOW_RESULTS` | PC | `pushId` | `SHOW_RESULTS_RESULT` |
| `REVEAL_ANSWER` | PC | `pushId` | `REVEAL_ANSWER_RESULT` |
| `END_SESSION` | PC | — | `END_SESSION_RESULT` |
| `SUBMIT_ANSWER` | participant | `pushId` + answer (§6.8) | `SUBMIT_ANSWER_RESULT` |
| `LEAVE` | both | — | `LEAVE_RESULT`, then the socket closes |

- A PC-only request sent by a participant, or `SUBMIT_ANSWER` sent by the PC, gets `status: ERROR` with `FORBIDDEN`.
- Frames from one socket are processed **strictly in order**.

### 6.1 START_SESSION (PC)
Needed only when `rts.room.start-on-pc-join=false`. By default the run starts when the PC connects.
```json
{"event":"START_SESSION","requestId":"pc-1"}
```
Reply data: `{"roomId":"R-…","status":"LIVE","created":true}`. `created` is `false` if the run was already live. A new run broadcasts `SESSION_STARTED` to participants.

### 6.2 PUSH_QUESTION (PC)
```json
{
  "event": "PUSH_QUESTION",
  "requestId": "pc-2",
  "data": {
    "questionId": "Q-101",
    "timerSec": 30,
    "question": {
      "type": "SINGLE",
      "text": "Which policy introduced Mission Karmayogi?",
      "options": ["NEP", "NPCSCB", "DoPT 2019", "None"],
      "correct": [1],
      "maxChars": 200
    }
  }
}
```

| Field | Rules |
|---|---|
| `question.type` | `SINGLE`, `MULTI`, `TEXT`, `WORD_CLOUD` |
| `question.text` | required, not blank |
| `question.options` | `SINGLE`/`MULTI`: 2–10 options. Not used by the other types. |
| `question.correct` | optional: option indexes in range; at most one for `SINGLE`. Without it, the question isn't graded (`REVEAL_ANSWER` is refused). |
| `question.maxChars` | `TEXT` only: capped at `rts.room.max-text-chars` (500) |
| `questionId` | optional; overrides `question.questionId` |
| `timerSec` | optional; > 0 closes answers automatically after N seconds |

- Only allowed while the survey is `LIVE` (otherwise `NOT_LIVE`).
- Pushing a new question **closes answers on the previous one**: `ANSWERS_STOPPED` with reason `NEXT_QUESTION`.
- Invalid input returns `BAD_MESSAGE`.

Reply data: `{"pushId":"P-3","questionId":"Q-101","endsAt":1794468298786}`

Then:
- `QUESTION_PUSHED` goes to all participants;
- about 2 s later, `PUSH_DELIVERY` goes to the PC;
- while answers are open, `LIVE_STATS` and `LIVE_RESULTS` go to the PC every second.

### 6.3 STOP_ANSWERS (PC)
```json
{"event":"STOP_ANSWERS","requestId":"pc-3","data":{"pushId":"P-3"}}
```
Reply data: `{"pushId":"P-3","answered":143}`. Then `ANSWERS_STOPPED` (reason `BY_COORDINATOR`) goes to everyone.

### 6.4 RESUME_ANSWERS (PC)
```json
{"event":"RESUME_ANSWERS","requestId":"pc-4","data":{"pushId":"P-3","timerSec":15}}
```
Reply data: `{"pushId":"P-3","endsAt":…}`. Then `ANSWERS_RESUMED` goes to everyone.

### 6.5 SHOW_RESULTS (PC)
```json
{"event":"SHOW_RESULTS","requestId":"pc-5","data":{"pushId":"P-3"}}
```
Reply data: `{"pushId":"P-3"}`. Then `RESULTS_SHOWN` with the results (§7.3) goes to everyone.

### 6.6 REVEAL_ANSWER (PC)
```json
{"event":"REVEAL_ANSWER","requestId":"pc-6","data":{"pushId":"P-3"}}
```
Allowed only for a graded question (one with `correct`). Reply data: `{"pushId":"P-3"}`. Then `ANSWER_REVEALED` `{"pushId":"P-3","correct":[1]}` goes to everyone.

### 6.7 END_SESSION (PC)
```json
{"event":"END_SESSION","requestId":"pc-7"}
```
Reply data: `{"roomId":"R-…","pushed":5,"participants":143}`. Then `SESSION_ENDED` (reason `ENDED_BY_COORDINATOR`) goes to everyone, and every socket of the survey is closed with **1000**.

### 6.8 SUBMIT_ANSWER (participant)
One answer per participant per question. The answer field depends on the question type:

| Type | `data` |
|---|---|
| `SINGLE` | `{"pushId":"P-3","choice":[1]}`: exactly one index |
| `MULTI` | `{"pushId":"P-3","choice":[0,2]}`: one or more distinct indexes |
| `TEXT` | `{"pushId":"P-3","text":"…"}`: not blank, at most `maxChars` |
| `WORD_CLOUD` | `{"pushId":"P-3","words":["growth","learning"]}`: 1–3 words, each 1–30 characters (stored lower-case) |

```json
{"event":"SUBMIT_ANSWER","requestId":"u7-4","data":{"pushId":"P-3","choice":[1]}}
```
Reply:
```json
{"event":"SUBMIT_ANSWER_RESULT","requestId":"u7-4","ts":…,"status":"RECORDED","data":{"pushId":"P-3"}}
```

`NOT_RECORDED` reasons (`error.code`):

| Code | Meaning |
|---|---|
| `ALREADY_ANSWERED` | this user already answered this question (on any socket or pod) |
| `ANSWERS_STOPPED` | answers are closed (by the PC, the timer, the next question, or a pause) |
| `NOT_CURRENT_QUESTION` | `pushId` isn't the live question |
| `NO_ACTIVE_QUESTION` | no question has been pushed yet |
| `INVALID_ANSWER` | wrong shape for the question type, or `pushId` missing |

A recorded `TEXT` answer is also sent to the PC as `LIVE_TEXT_ANSWERS`.

### 6.9 LEAVE (both)
```json
{"event":"LEAVE","requestId":"x-9"}
```
- Reply: `LEAVE_RESULT` with status `OK`, then the server closes the socket with **1000**.
- A participant's LEAVE is a clean exit: no `PARTICIPANT_LEFT` is sent.
- If the **last PC socket** leaves, the survey ends (`SESSION_ENDED`, reason `COORDINATOR_LEFT`).

### 6.10 PING (both): app-level heartbeat
```json
{"event":"PING","data":{}}
```
- Reply: `{"event":"PONG","ts":1764060000000,"data":{}}` (with `data.requestId` if the PING had a `requestId`).
- Send one every **20 s** (web page) or more often (the Rust client uses 5 s by default). It is ordinary data in both
  directions, so load balancers and proxies that ignore WebSocket ping/pong control frames still see the socket
  as active and do not close it as idle.
- Any frame, this one included, also counts for the server's own idle check (`rts.ws.idle-timeout`).
- Cheap: no Redis access, nothing broadcast.

---

## 7. Server → client events

### 7.1 Event list

| Event | Sent to | When | `data` |
|---|---|---|---|
| `SESSION_STATE` | the connecting socket | right after connecting (and after every reconnect) | §7.2 |
| `SESSION_STARTED` | participants | a new run starts | `{roomId}` |
| `QUESTION_PUSHED` | participants | PC pushed a question | the question for learners (§7.4) |
| `ANSWERS_STOPPED` | everyone | answers closed | `{pushId, reason}`: `BY_COORDINATOR`, `TIMER`, `NEXT_QUESTION` |
| `ANSWERS_RESUMED` | everyone | PC reopened answers | `{pushId, endsAt}` |
| `RESULTS_SHOWN` | everyone | PC showed results | results (§7.3) |
| `ANSWER_REVEALED` | everyone | PC revealed the answer | `{pushId, correct:[…]}` |
| `COORDINATOR_AWAY` | participants | the PC's connection dropped; survey PAUSED | `{waitSec}`: how long the server waits before ending it |
| `COORDINATOR_BACK` | participants | the PC reconnected; survey LIVE again | `{}` |
| `SESSION_ENDED` | everyone | the run ended; the server then closes the socket | `{reason}`: `ENDED_BY_COORDINATOR`, `COORDINATOR_LEFT`, `COORDINATOR_TIMEOUT` |
| `PARTICIPANT_JOINED` | PC | a learner connected (survey running) | `{userId, name, pod, connected}` |
| `PARTICIPANT_LEFT` | PC | a learner's last socket closed without LEAVE | `{userId, name, reason, connected}`; reason `CONNECTION_LOST` |
| `PUSH_DELIVERY` | PC | about 2 s after each push | `{pushId, delivered, failed:[{userId}]}` |
| `LIVE_STATS` | PC | every 1 s while LIVE with a question, only when the numbers change | `{pushId, connected, delivered, failed, answered}` |
| `LIVE_RESULTS` | PC | with `LIVE_STATS`, while answers are open | results (§7.3) |
| `LIVE_TEXT_ANSWERS` | PC | each recorded `TEXT` answer | `{pushId, items:[{name, text}]}` |
| `ERROR` | one socket | invalid frame, bad pass, limit, temporary failure | `error: {code, message}` |

### 7.2 SESSION_STATE
The **first message after every connect**. It carries everything needed to continue from where the survey is now. **Missed events and earlier questions aren't replayed**; only the current question is included.

Participant:
```json
{
  "event": "SESSION_STATE", "roomId": "R-1a2b3c4d", "ts": 1794468268786,
  "data": {
    "status": "LIVE",
    "role": "PARTICIPANT",
    "roomId": "R-1a2b3c4d",
    "pod": "cb-ext-rts-service-5bdb8fd5c7-b4lr7",
    "connected": 143,
    "currentPush": {
      "pushId": "P-3", "questionId": "Q-101", "type": "SINGLE",
      "text": "Which policy introduced Mission Karmayogi?",
      "options": ["NEP", "NPCSCB", "DoPT 2019", "None"],
      "answersOpen": true, "endsAt": 1794468298786,
      "resultsShown": false, "answerRevealed": false
    },
    "myAnswer": {"status": "RECORDED"}
  }
}
```
- `status`: `WAITING`, `LIVE`, `PAUSED` or `ENDED`.
- `currentPush`: absent if no question is live.
- `currentPush.results`: added if the PC has shown the results.
- `currentPush.correct`: added for participants only if the answer has been revealed.
- `myAnswer`: present if this user already answered the current question. Disable the answer form when it is.

PC, in addition:
- `participants: [{userId, name, connected}]`: everyone who has joined, connected or not.
- `currentPush.correct`, `resultsShown` and `answerRevealed`.
- `currentPush.textAnswers: [{userId, name, text}]` for a `TEXT` question.

### 7.3 Results (RESULTS_SHOWN, LIVE_RESULTS, currentPush.results)

| Type | Shape |
|---|---|
| `SINGLE` / `MULTI` | `{"pushId":"P-3","total":143,"counts":[12,98,30,3]}`: `counts[i]` = answers that picked option `i` |
| `WORD_CLOUD` | `{"pushId":"P-4","total":120,"top":[["growth",41],["learning",33],…]}`: the top 30 words with counts |
| `TEXT` | `{"pushId":"P-5","total":88}`: the PC gets the texts themselves through `LIVE_TEXT_ANSWERS` / `textAnswers` |

### 7.4 QUESTION_PUSHED (what participants see)
```json
{
  "event": "QUESTION_PUSHED", "roomId": "R-1a2b3c4d", "ts": 1794468268786,
  "data": {
    "pushId": "P-3", "questionId": "Q-101", "type": "SINGLE",
    "text": "Which policy introduced Mission Karmayogi?",
    "options": ["NEP", "NPCSCB", "DoPT 2019", "None"],
    "answersOpen": true, "endsAt": 1794468298786
  }
}
```
The **correct answer is never sent to participants** until `ANSWER_REVEALED`. `maxChars` is included for `TEXT` questions only.

---

## 8. Error codes

| Code | Where | Meaning / what the client does |
|---|---|---|
| `UNAUTHORIZED` | `ERROR`, then close 4401 | pass missing, used or expired → get a new pass, reconnect |
| `PARTICIPANT_LIMIT_REACHED` | `ERROR`, then close 4429 | survey full (200) → don't retry automatically |
| `TRY_AGAIN` | `ERROR` / `*_RESULT` | temporary server problem (for example Redis) → retry or reconnect |
| `BAD_MESSAGE` | `ERROR` / `*_RESULT` | invalid JSON, unknown event, invalid question |
| `FORBIDDEN` | `*_RESULT` | the request isn't allowed for this role |
| `NOT_LIVE` | `*_RESULT` | the survey isn't LIVE (WAITING, PAUSED or ENDED) |
| `NOT_CURRENT_QUESTION` | `*_RESULT` | `pushId` isn't the live question |
| `NOT_GRADED` | `REVEAL_ANSWER_RESULT` | the question has no correct answer |
| `ALREADY_ANSWERED`, `ANSWERS_STOPPED`, `NO_ACTIVE_QUESTION`, `INVALID_ANSWER` | `SUBMIT_ANSWER_RESULT` | see §6.8 |
| `ORIGIN_NOT_ALLOWED` | HTTP 403 at handshake | the page's origin isn't allowed |

---

## 9. Close codes

| Code | Reason | Cause | Client action |
|---|---|---|---|
| 1000 | normal | `SESSION_ENDED`, or after `LEAVE` | done; don't reconnect |
| 1001 | `CONNECTION_LOST` | no frame (including pong) from the client for 50 s | reconnect with a new pass |
| 1001 | going away | the pod is shutting down (deploy, scale-down) | reconnect at once; the state is kept in Redis |
| 1008 | `TOO_SLOW` | the client reads too slowly (256 frames queued) | reconnect |
| 1008 | policy violation | dev mode without `rtsCode` | fix the URL |
| 1011 | `TRY_AGAIN` | the server couldn't register the socket | reconnect after a short delay |
| 4401 | `UNAUTHORIZED` | bad pass | new pass, reconnect |
| 4429 | `PARTICIPANT_LIMIT_REACHED` | survey full | don't retry automatically |
| 1006 | (none) | the network or a proxy dropped the connection without a close frame | reconnect with a new pass |

---

## 10. Keep-alive, limits and timeouts

| Setting | Value | Effect |
|---|---|---|
| `rts.ws.ping-interval` | 20 s | the server sends a WebSocket **ping** frame to every socket; browsers answer with a pong automatically |
| `rts.ws.idle-timeout` | 50 s | a socket with no inbound frame (pong included) for 50 s is closed (1001) |
| `rts.ws.max-frame-payload` | 65,536 bytes | larger frames are rejected |
| `rts.ws.send-queue` | 256 frames | a socket with this many unsent frames is dropped (1008) |
| `rts.room.max-participants` | 200 | per survey; the PC isn't counted |
| `rts.room.pc-wait-timeout` | 5 min | a PAUSED survey ends (`COORDINATOR_TIMEOUT`) if no PC returns |
| `rts.room.live-stats-interval` | 1 s | `LIVE_STATS` / `LIVE_RESULTS` cadence to the PC |
| `rts.room.delivery-report-delay` | 2 s | `PUSH_DELIVERY` after a push |
| `rts.room.max-text-chars` | 500 | upper limit for `TEXT` answers |
| `rts.auth.pass-ttl` | 60 s | a join pass must be used within 60 s |
| `rts.room.ttl` / `ttl-after-end` | 12 h / 1 h | lifetime of a survey's Redis keys while it runs / after it ends |

**Infrastructure in front of the service (dev, measured):**
- **nginx** `/rts/ws` allows WebSockets for up to 3600 s (`proxy_read_timeout` / `proxy_send_timeout`), with buffering off.
- **Google Cloud load balancer:** currently cuts every WebSocket after **300 s**, active or not (close 1006). The client must reconnect; a fix (a longer backend timeout) is with DevOps.
- **Portal service worker:** in a browser that has opened the portal, `/rts/` is captured by the portal's Angular service worker. Open `/rts/index.html` until `/rts` is excluded in the portal's `ngsw-config.json`.

---

## 11. Reconnecting

Reconnects are expected (network changes, pod restarts, the load balancer timeout). The client should:

1. **On close**, decide by close code (§9). Stop on 1000 and 4429; otherwise reconnect.
2. Call `POST /rts/v1/join` again for a **new pass**. Passes are single-use.
3. Open `/ws?pass=…`, possibly on a different pod.
4. Rebuild the screen from **`SESSION_STATE`**: status, current question, whether answers are open, the user's own answer, and results or the correct answer if already shown.
5. Back off between attempts (for example 1 s, 2 s, 4 s … up to about 30 s), and give up after a few attempts with a "Reconnect" button. The demo page retries 6 times.

What the server keeps across a reconnect:
- The **same user** is recognised by `userId`, so the answer isn't counted twice (`ALREADY_ANSWERED`, and `myAnswer` in `SESSION_STATE`).
- A **PC** that drops pauses the survey (`COORDINATOR_AWAY`); reconnecting within 5 minutes resumes it (`COORDINATOR_BACK`).
- A learner with two tabs, or one that reconnects before the old socket times out, isn't reported as left.

---

## 12. Multi-pod behaviour

- **All survey state is in Redis:** status, current question, answers, counts, the roster and the pass store. Pods hold only their own sockets.
- Every change is **written to Redis first** (atomic Lua scripts), then **published** on the survey's Pub/Sub channel. Every pod with sockets of that survey writes the event to its matching sockets (`PARTICIPANTS`, `COORDINATORS` or `ALL`).
- A PC on pod A and learners on pod B work the same as on one pod. Measured on dev: cross-pod delivery 100%, question → participant p95 about 50 ms.
- Each pod heartbeats in Redis every 5 s. If a pod dies (no heartbeat for 20 s), another pod counts its sockets out, so the PC sees `PARTICIPANT_LEFT` and a lost PC pauses the survey.
- **Ordering:** frames from one socket are handled in order. Events of one survey reach a socket in the order they were published.

---

## 13. Example: one question, end to end

![One question, end to end](images/rts-question-sequence.png)

---

## 14. Client checklist

- [ ] Get a **new pass** for every connection; open the socket within 60 s.
- [ ] Use the page's origin (browser) or no `Origin` header (scripts).
- [ ] Treat **`SESSION_STATE`** as the source of truth after every connect.
- [ ] Send a unique `requestId` with each request and match `*_RESULT` replies to it.
- [ ] Always send the current `pushId` with answers and controls.
- [ ] Disable the answer form after `RECORDED`, `ALREADY_ANSWERED` or `ANSWERS_STOPPED`.
- [ ] Run the countdown from `endsAt` (server time) and use `ts` to correct for clock skew.
- [ ] Reconnect on 1001, 1006, 1008, 1011 and 4401 with backoff; stop on 1000 and 4429.
- [ ] Don't send binary frames or frames over 64 KB.

---

## 15. Pending changes from the 10 Nov review

These change the protocol and aren't implemented in this version:

| Review item | Effect on this protocol |
|---|---|
| Question timer on the client; server only rejects late answers | `timerSec` / `endsAt` stay; the server-side timer and `ANSWERS_STOPPED` with reason `TIMER` may be removed; late answers get a time-out reason |
| One common response format for all question types | the `SUBMIT_ANSWER` `data` shapes (§6.8) and the results shapes (§7.3) will be unified |
| Persist each question's summary (Kafka event to the DB) | no WebSocket change; a summary is published when answers close |
| Fewer Redis keys / MVP scope | some PC-only events (`PUSH_DELIVERY`, `LIVE_STATS`) may be reduced |
