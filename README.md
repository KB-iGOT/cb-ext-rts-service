# cb-ext-rts-service

A Real Time Survey (RTS) lets a Program Coordinator ask learners in a classroom session a few quick questions and see
their answers as they come in. The coordinator controls questions, answer timing, and results.

Real Time Survey (RTS) WebSocket server. Survey state lives in **Redis**, shared by every pod, so any pod serves
any PC or learner and a pod restart does not lose a survey. Redis is required: there is no in-memory mode.
It speaks the protocol of the HLD (§9).
Java 17 · Spring Boot 3.4 · WebFlux on Reactor Netty.

## What it does

| Use case | Messages |
|---|---|
| Learner opens the survey before the PC starts | gets `SESSION_STATE {status: WAITING}` |
| PC starts | `START_SESSION` → everyone waiting gets `SESSION_STARTED` (a second Start does not create a second room) |
| PC pushes a question (optional timer) | `PUSH_QUESTION` → learners and Stage View get `QUESTION_PUSHED` (no correct answer), every coordinator's Deck gets it with the correct answer (a co-trainer follows the PC); the PC gets `PUSH_DELIVERY {delivered, failed}` 2 s later |
| Learner answers | `SUBMIT_ANSWER` → `RECORDED`, or `NOT_RECORDED` with `ANSWERS_STOPPED`, `ALREADY_ANSWERED`, `INVALID_ANSWER`, `NOT_CURRENT_QUESTION`, `NO_ACTIVE_QUESTION` |
| PC live view | `LIVE_STATS` / `LIVE_RESULTS` every second while numbers change; `LIVE_TEXT_ANSWERS` for free text; `ANSWER_RECEIVED {userId, name, answeredOn, choice, choiceLabels / words, isCorrect}` per answer (PC's controls only) for the "Who responded" panel; after a refresh `currentPush.responderGroups`: Correct / Incorrect for graded multiple choice, by option for the other choice questions |
| PC controls | `STOP_ANSWERS`, `RESUME_ANSWERS`, `SHOW_RESULTS` / `HIDE_RESULTS` (results on the learners' screens on / off), `REVEAL_ANSWER` (graded: correct options; open-ended: the answers, without names) |
| Learner joins a running survey | PC gets `PARTICIPANT_JOINED {userId, name, pod, connected}` (learners who joined while WAITING are counted in the PC's `SESSION_STATE.connected`) |
| Learner leaves or drops | PC gets `PARTICIPANT_LEFT {reason: LEFT / CONNECTION_LOST}` |
| PC's network drops | survey `PAUSED`, learners get `COORDINATOR_AWAY`; PC reconnects → `COORDINATOR_BACK`; no return within `rts.room.pc-wait-timeout` → ended |
| PC ends or leaves | `END_SESSION` / `LEAVE` → everyone gets `SESSION_ENDED`, then the sockets are closed |
| Limits | 200 participants per survey (close 4429); slow reader dropped after 256 queued frames (close 1008); no frame for 50 s → closed as lost; pings every 20 s |
| Pod shutdown | every socket closed with 1001 so clients reconnect |

## Who is connecting: #14 validate and one-time passes (Tech Design 4.4)

The role is never taken from the client. Every socket opens the same way; there is no other mode:

1. `POST /rtsapi/v1/program/{programId}/batch/{batchId}/session/{sessionId}/groups/{groupId}/validate` with
   `{"request": {"action": "LAUNCH" | "JOIN", "view": "DECK" | "STAGE", "rtsCode": "…", "joinAs": "PARTICIPANT"?}}`
   (`joinAs`: learner portal only, so a coordinator enrolled in the batch joins as a learner) and the caller's token in
   `x-authenticated-user-token` (portal: uiproxy adds it at `/apis/proxies/v8/rtsapi/v1/…`; app: Kong). **userId and
   name come from the Keycloak token** (RS256, checked with the realm key: the `/keys/` folder at
   `accesstoken.publickey.basepath`, `RTS_AUTH_JWT_PUBLIC_KEY` / `KEYCLOAK_PUBLIC_KEY`, or `RTS_AUTH_JWT_JWKS_URI`;
   issuer `RTS_AUTH_JWT_ISSUER`, else sso.url + realm). Then `CassandraSessionAccess` (`LaunchService`) decides the
   role and the live status: coordinators of the program (cb-ext), rights on the batch, the batch running today, the
   group placed on this batch session, enrolment and the join code; LAUNCH sets the batch session LIVE once in
   `rts_session_link`; learners need LIVE. Reply (platform envelope)
   `result: {pass, expiresIn, wsUrl, role, view, liveStatus, launchedOn, userName, roomKey}`; errors 401
   `RTS_UNAUTHORIZED`, 403 `RTS_FORBIDDEN` / `RTS_NOT_ENROLLED`, 409 `RTS_SESSION_NOT_LIVE` / `RTS_RUN_ENDED`, 400
   `RTS_INVALID_REQUEST` / `RTS_INVALID_CODE`.
2. `wss://host/rts/ws?pass=...`. The pass `{userId, name, role, view, programId, batchId, sessionId, groupId,
   roomKey}` is used up when the socket opens (Redis `GETDEL`, any pod); a missing, used or expired pass gets
   `ERROR UNAUTHORIZED`, then close **4401**, so the client calls #14 again. Identity, room and role come only
   from the pass. roomKey = first 22 characters of base64url(SHA-256(programId|batchId|sessionId|groupId)).
3. Every connection uses a new pass: a reconnect is step 1 again (action JOIN), and the server matches it to the
   same person by user id (same answers, current state). A coordinator may instead reconnect with
   `/ws?resume=...` (the resume token in its `SESSION_STATE`, up to `rts.auth.resume-max-age`).

There is no origin check: any page (portal, CBP, the app's WebView) may open the socket, which does nothing without a
pass, and sockets never use cookies.

## Room rules and Kafka events (Protocol §17)

- The room waits in WAITING (the lobby) until the PC sends `START_SESSION` (`rts.room.start-on-pc-join=false`); the
  PC sees learners arrive (`PARTICIPANT_JOINED`). An ENDED room never starts again (Run again is a copy of the group).
- Questions as the deck API returns them: options `[{id, text, imageUrl}]` (2–20), `mode` GRADED (with
  `correctOptionIds`) or POLL; open-ended up to 300 characters, word cloud 3 words of 20. Answers send option ids;
  results count per option id. One answer per learner per question, also when the PC shows it again (Prev).
- No server timer: screens count down from `endsAt`; at 0 the PC's screen sends `STOP_ANSWERS {reason: TIMER}`
  (the first STOP closes it); answers later than `endsAt` + 2 s (`rts.room.late-answer-grace`) are refused.
- Stage View (`view=STAGE`): a read-only coordinator socket; it may send only PING and LEAVE and never counts as a PC.
- Kafka topic `rts.response` (key `programId|batchId|sessionId|groupId`): `RTS_QUESTION_RESPONSES` once per
  question close (all its answers, `isCorrect` for GRADED), then `RTS_SESSION_ENDED`. Each event is kept in Redis
  until Kafka acknowledges it and re-sent in order by any pod (`RoomEvents`). `RTS_KAFKA_ENABLED=false` only logs
  them; the broker list is `kafka_urls` (below).

## rts.response consumer (REST module, Tech Design 4.6.2)

`RtsResponseConsumer` (Spring Kafka, group `rts-api-persister`, `rtsapi.response-consumer.*`) reads the events above
and writes Cassandra with `RtsResponseWriter`:

- `RTS_QUESTION_RESPONSES` → one `rts_response` row per learner ((program, batch, session, group), question, user):
  user_name, answer JSON, is_correct, answered_on, push_seq, closed_on, closed_reason. Nothing for a question nobody answered.
- `RTS_SESSION_ENDED` → the batch's `rts_session_link` row: live_status ENDED, ended_on, ended_by, end_reason,
  joined_count, responder_count (distinct learners in the response partition, recounted). The WebSocket module also
  writes the end fields when the room ends (`LaunchService.end`, once); this write carries the same values, plus
  responder_count, so the row is complete whichever is written first.
- The interaction id is read from `rtsQuestionGroupId`; events queued before the rename carry `groupId` and are
  still read.
- Every pod joins the group; one room's events share a key, so they are written in order.
- Kafka client set-up as in the other iGOT services (`KafkaConsumerConfiguration`: String key and value, offsets
  committed automatically, `kafka.offset.reset.value`, `kafka.max.poll.*`, `kafka.auto.commit.interval.ms`).
- Fire and forget: an event that fails (Cassandra down or slow, or an event that can't be read) is logged at ERROR
  with its key, partition and offset, and the consumer goes on. It is not retried; while the topic keeps it, it can
  be read again from that partition and offset. Every write uses the full primary key, so writing an event again
  changes nothing. Unknown event types are skipped.
- Topic to create: `rts.response` (12 partitions, 7 days). Off with `RTS_KAFKA_ENABLED=false`
  (or `RTSAPI_RESPONSE_CONSUMER_ENABLED=false` to run only the producer on a pod).
- Environment variables, named as in sunbird-lms-service so DevOps uses the same `{{kafka_urls}}`
  (set them in the service's env template in the devops repo, like `sunbird_lms-service.env`):

  | Variable | Default | Meaning |
  |---|---|---|
  | `kafka_urls` | `localhost:9092` | Broker list, e.g. `{{kafka_urls}}` (as in `sunbird_lms-service.env`) |
  | `kafka_topics_rts_response` | `rts.response` | Topic, e.g. `{{env}}.rts.response` |
  | `kafka_linger_ms` | `5` | Producer linger |
  | `RTS_KAFKA_ENABLED` | `true` | `false` only where there is no Kafka |
  | `RTSAPI_RESPONSE_CONSUMER_ENABLED` | `RTS_KAFKA_ENABLED` | `false` to run only the producer |
- Cassandra: `rts_response` and the end columns of `rts_session_link` are in `scripts/dev/rts-response.cql`.
- Not yet: the Elasticsearch `responseCount` of the library (the index has no such field yet).

`RtsResponseKafkaFlowTest` runs a live session over WebSockets through an embedded Kafka broker to the consumer.

## Reports (REST module)

Three APIs for the Reports tab, all `POST` with `{"request": {"programId", "batchId", "sessionId",
"rtsQuestionGroupId", …}}` (where it ran, as for connect):

| API | Extra fields | Returns |
|---|---|---|
| `/rts/v1/live-interaction/report/summary` | – | The question cards (JSON): responses, % correct and incorrectCount, every option's label (A, B, …), count and %, every word, open-ended answers |
| `/rts/v1/live-interaction/report/respondents` | `questionId`, `optionId`? or `word`? | "Who responded" (JSON): the learners of the question, option or word, with their answer; graded multiple choice in `responderGroups` Correct / Incorrect (with `correctLabels` and each learner's `choiceLabels`) |
| `/rts/v1/live-interaction/report` | `reportType`: `RESPONDENTS` \| `QUESTION_RESULTS` | That CSV file (`text/csv`, attachment), layout of the sample reports (UTF-8 with BOM); question and option text as plain text (the editor's HTML tags and entities taken out) |

- `rts_{batchId}_{rtsQuestionGroupId}_respondents.csv`: Program Name, Program ID, Batch ID, User ID, Participant,
  Q no, Question, Type, Mode, Response, Is correct, Timestamp. One row per learner per question (open-ended answers
  included); several options or words joined with ` | `; Is correct Yes / No for graded questions; Timestamp in IST.
- `rts_{batchId}_{rtsQuestionGroupId}_question_results.csv`: Batch ID, Q no, Question, Type, Mode, Answer / option,
  Responses, Share %, Is correct. Every option (most chosen first; share of the learners who answered), every
  word-cloud word (once per learner; share of all words), one row per open-ended question.

Only for a Program Coordinator or a trainer with rights on the batch (as LAUNCH; also after the batch has ended), and
only after the run ended: before, 409 `RTS_SESSION_NOT_ENDED`. Errors are the JSON envelope. All three read the same
data the same way (`ReportService.load`: the interaction's questions, locked at launch, and one read of the run's
`rts_response` partition), so the tab and the files show the same numbers. Kong: covered by the connect route
(`/rts/v1/live-interaction*`); uiproxy needs the three paths in its whitelist.

## Build, test, run

```bash
docker run -d -p 6379:6379 redis:7       # tests and the service need Redis
mvn clean package                      # runs the tests (whole survey over real sockets, on Redis)
RTS_AUTH_JWT_PUBLIC_KEY=<realm key> kafka_urls=<broker:9092> POD_NAME=local-1 PORT=8081 \
    java -jar target/cb-ext-rts-service.jar   # Redis on localhost:6379; #14 also needs Cassandra and cb-ext
```

The tests open every socket with a one-time pass (`TestPasses` writes it as #14 does) and sign tokens with a test
realm key (`TestTokens`), so they run the same code paths as real clients.

`POD_NAME` is only a label for logs and `/stats` (default `local-1`). In Kubernetes it is set from the pod name.

## Measuring one pod

| Endpoint | What |
|---|---|
| `GET /stats` | sockets (open, peak), surveys by status, frames in/out per second, CPU cores used, heap/direct memory, **KB per connection**, fan-out time p50/p95/p99, GC, drops |
| `POST /stats/gc` | full GC, then `/stats` (clean KB-per-connection figure) |
| `GET /actuator/prometheus` | the same as `rts_*` metrics plus JVM metrics, for Grafana |
| log | one `STATS ...` line every 10 s |

Measured on a laptop (28 Oct 2026, with the former load generator, since removed), 1 core, 1.5 GB heap, a question
every 30 s, MIX types:

| Live sessions × 200 | Sockets | push p95 / p99 | answer p95 | CPU cores | Heap used | Verdict |
|---|---|---|---|---|---|---|
| 140 | 28,000 | 4 / 133 ms | 1 ms | 0.17 | 522 MB | OK |
| 260 | 52,000 | 5 / 238 ms | 2 ms | 0.21 | 1,033 MB | OK |
| 320 | 64,000 | 40 / 378 ms | 68 ms | 0.23 | 1,174 MB | OK, latency rising |
| 380 | 76,000 | 220 / 508 ms | 384 ms | 0.34 | 1,232 MB (85 %) | GC 10 % of time |

Memory, not CPU, is the limit: about 17–20 KB per socket, so heap size decides sessions per pod.

## Where the survey state lives: Redis

All room state, passes, the Kafka outbox and pod heartbeats are in Redis, shared by all pods: any pod serves any PC
or learner, and a pod restart or crash does not lose a survey (clients reconnect to any pod and continue).

Set `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD` (else `IGOT_REDIS_HOST`/`IGOT_REDIS_PORT` from the shared iGOT
ConfigMap, else localhost:6379). The pod does not start if Redis is unreachable (log: "Unable to connect to Redis");
if Redis drops while running, joins and answers reply `TRY_AGAIN`. Layout (LLD §4), keys carry the hash tag `{rk}` = roomKey
(written `{code}` below):

| Key | Type | Holds |
|---|---|---|
| `rts:{code}:room` | hash | roomId (= roomKey), status, coordinatorId, pausedAt, pushCount, current pushId / questionId / question, open, endsAt, shown, revealed, programId / batchId / sessionId / groupId |
| `rts:{code}:people` | hash | learner userId → `{open sockets}|{name}` for everyone who joined (kept at 0 after leaving: lobby list, joinedCount); `~connected` = learners connected now (the 200 cap, one atomic script; two tabs = one learner) |
| `rts:{code}:pcs` | set | PC (DECK) socket ids; the room pauses only when the last one drops; Stage View is not counted |
| `rts:{code}:questions` | hash | `{questionId}:{attr}` for every question pushed: state (OPEN / CLOSING / CLOSED), type, mode, pushSeq, pushedOn, and of its latest push pushId, q, shown, revealed |
| `rts:{code}:q:{questionId}:resp` | hash | who answered this question (any push; one field per learner, so a second answer is refused) and their answers for the Kafka event |
| `rts:{code}:{pushId}:cnt / words / texts` | hash / zset / list | total + count per option id (`c:o1` …), `dlv` sockets the question was written to (summed over pods), `f:{userId}` who it failed for; word-cloud counts; open-ended answers (userId, name, text) |
| `rts:{code}:out:{questionId}` / `out:~end`, `rts:{code}:pending`, `rts:flush` | string / zset / zset | Kafka outbox: events not yet acknowledged, in send order; rooms with unsent events |
| `rts:pass:{id}` | string | one-time pass written by #14; expires after 60 s; removed on use |
| channel `rts:room:{code}` | pub/sub | every survey event; each pod with sockets of the survey writes it to them |
| `rts:pods` | zset | pod instance (name + random suffix) → last heartbeat |
| `rts:pod:{podId}:conns` | hash | socket id → code, userId, name, role of each socket on that pod |
| `rts:paused` | zset | survey code → pausedAt, while PAUSED |

Every check-then-change is one Lua script (start, pause/resume, end, push, close, reopen, mark, submit, join,
leave). Keys expire 12 h after start and 1 h after the room ends, except what the Kafka outbox may still need
(responses, question state, unsent events: 12 h).

Measured on a laptop (28 Oct 2026), 2 pods + 1 Redis, 30 surveys × 200 with every survey split over both pods:
6,000/6,000 sockets, every question to every learner, every answer recorded, push p95 3 ms, Redis ≈ 5,500
ops/s (about one Redis operation per learner per second; scale this to size Redis). `kill -9` of the pod holding
the PC mid-question: the PC and learners reconnected to the other pod and found the same question, still LIVE,
with the answers given on the dead pod kept.

A pod that crashes runs no "left" step for its sockets, so every pod heartbeats (`rts.pod.heartbeat`, 5 s) and
records its sockets in Redis. A pod silent for `rts.pod.dead-after` (20 s) is claimed by one other pod, which counts
its sockets out: the PC gets `PARTICIPANT_LEFT {reason: CONNECTION_LOST}`, and if it held the last PC socket the
survey pauses (`COORDINATOR_AWAY`). A learner who already reconnected elsewhere is not reported as left (the same
holds for closing one of two tabs). The same sweep ends paused surveys whose PC wait ran out, so that no longer
depends on the pod that paused them. A pod that stalls past dead-after and comes back finds it was taken for dead
and closes its sockets so the clients reconnect and are counted again. Keep dead-after the same on every pod.

While the survey runs, anyone can come back and carries on from where the survey is now. A client that reconnects
gets everything in `SESSION_STATE`; events it missed are not replayed and nothing about earlier questions is sent:
the current question, its own answer, and, if the PC showed them meanwhile, the results and (learners) the correct
answer. A PC also gets `participants` (everyone who joined, `connected` or not) and, for a free-text question, its
`textAnswers` so far (kept in `rts:{code}:{pushId}:texts`), which otherwise reach the PC only as live events, and
(PC's controls, not Stage View) `responders`: who answered the current question and when, from its saved responses.

Tests: `SurveyFlowTest`, `RoomRulesTest` (lobby, ended rooms, one answer per question, TIMER stop and grace, Stage
View, Kafka events and the outbox with Kafka down), `ValidatePassTest` (#14 and passes) and `PcJoinTest` run the
flows on Redis;
`RedisTwoPodsTest` runs a survey across two pods and loses one mid-survey; `RedisPodCrashTest` leaves a crashed
pod behind in Redis and checks the clean-up. All of them except
`JwtIdentityVerifierTest` need Redis on localhost:6379 and are skipped without it, so the Jenkins build does not
need Redis (run them locally before pushing).

## Files

| File | Role |
|---|---|
| `RtsWebSocketHandler` | one call per socket: read identity, join, frames in order, clean up |
| `SessionManager` | the protocol: change the state in the store, then announce it on the bus; timers, live stats, ping sweep |
| `SessionStore`: `RedisSessionStore` | survey state in Redis, changed with Lua scripts |
| `SessionBus`: `RedisSessionBus` | survey events to every pod with sockets of the survey |
| `ValidateController`, `SessionAccess`: `CassandraSessionAccess`, `JoinPasses` | #14 validate: token, role and live status, one-time pass; the pass is used up when the socket opens (`RtsWebSocketHandler`, close 4401 if not valid) |
| `RoomKeys` | roomKey from the four ids |
| `RoomEvents`, `EventSender`: `KafkaEventSender`, `LogEventSender` | Kafka events per closed question and at the end, through the Redis outbox |
| `rtsapi.events`: `RtsResponseConsumer`, `RtsResponseWriter`; `rtsapi.config.KafkaConsumerConfiguration` | the rts.response consumer: Cassandra writes, failures logged |
| `IdentityVerifier`: `JwtIdentityVerifier` | who is calling #14 and the REST APIs (Keycloak token) |
| `AuthStore`: `RedisAuthStore` | one-time passes |
| `PodPresence`: `RedisPodPresence` | pod heartbeat and socket records, so a crashed pod's sockets are counted out |
| `SessionView`, `Results`, `RtsError` | state snapshots, result bodies, request errors |
| `Conn` | one socket on this pod with its bounded send queue |
| `Frames` | JSON envelope, serialised once per broadcast |
| `Stats`, `StatsController` | capacity numbers |
| `ShutdownCloser` | closes sockets with 1001 on shutdown |
