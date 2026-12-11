# cb-ext-rts-service

A Real Time Survey (RTS) lets a Program Coordinator ask learners in a classroom session a few quick questions and see
their answers as they come in. The coordinator controls questions, answer timing, and results.

Real Time Survey (RTS) WebSocket server. Survey state lives in **Redis**, shared by every pod, so any pod serves
any PC or learner and a pod restart does not lose a survey. Redis is required: there is no in-memory mode.
It speaks the protocol of the HLD (§9). The client-side load generator is in `loadgen/`.
Java 17 · Spring Boot 3.4 · WebFlux on Reactor Netty.

## What it does

| Use case | Messages |
|---|---|
| Learner opens the survey before the PC starts | gets `SESSION_STATE {status: WAITING}` |
| PC starts | `START_SESSION` → everyone waiting gets `SESSION_STARTED` (a second Start does not create a second room) |
| PC pushes a question (optional timer) | `PUSH_QUESTION` → learners get `QUESTION_PUSHED` (no correct answer); the PC gets `PUSH_DELIVERY {delivered, failed}` 2 s later |
| Learner answers | `SUBMIT_ANSWER` → `RECORDED`, or `NOT_RECORDED` with `ANSWERS_STOPPED`, `ALREADY_ANSWERED`, `INVALID_ANSWER`, `NOT_CURRENT_QUESTION`, `NO_ACTIVE_QUESTION` |
| PC live view | `LIVE_STATS` / `LIVE_RESULTS` every second while numbers change; `LIVE_TEXT_ANSWERS` for free text |
| PC controls | `STOP_ANSWERS`, `RESUME_ANSWERS`, `SHOW_RESULTS`, `REVEAL_ANSWER` (graded only) |
| Learner joins a running survey | PC gets `PARTICIPANT_JOINED {userId, name, pod, connected}` (learners who joined while WAITING are counted in the PC's `SESSION_STATE.connected`) |
| Learner leaves or drops | PC gets `PARTICIPANT_LEFT {reason: LEFT / CONNECTION_LOST}` |
| PC's network drops | survey `PAUSED`, learners get `COORDINATOR_AWAY`; PC reconnects → `COORDINATOR_BACK`; no return within `rts.room.pc-wait-timeout` → ended |
| PC ends or leaves | `END_SESSION` / `LEAVE` → everyone gets `SESSION_ENDED`, then the sockets are closed |
| Limits | 200 participants per survey (close 4429); slow reader dropped after 256 queued frames (close 1008); no frame for 50 s → closed as lost; pings every 20 s |
| Pod shutdown | every socket closed with 1001 so clients reconnect |

## Who is connecting: #14 validate and one-time passes (Tech Design 4.4)

The role is never taken from the client. `rts.auth.mode=pass` (default):

1. `POST /rtsapi/v1/program/{programId}/batch/{batchId}/session/{sessionId}/groups/{groupId}/validate` with
   `{"request": {"action": "LAUNCH" | "JOIN", "view": "DECK" | "STAGE", "rtsCode": "…"}}` and the caller's token in
   `x-authenticated-user-token` (portal: uiproxy adds it at `/apis/proxies/v8/rtsapi/v1/…`; app: Kong). **userId and
   name come from the token** (RS256, realm public key `RTS_AUTH_JWT_PUBLIC_KEY` or JWKS URL `RTS_AUTH_JWT_JWKS_URI`,
   issuer `RTS_AUTH_JWT_ISSUER`). Then `SessionAccess` decides the role and the live status: today only
   `RTS_AUTH_ACCESS=demo` exists (role from the token's roles at `RTS_AUTH_JWT_ROLE_CLAIM` /
   `RTS_AUTH_JWT_COORDINATOR_ROLES`; LAUNCH sets the session LIVE once, kept in Redis; learners need LIVE; no
   batch, enrolment or join-code checks). The Cassandra checks of the REST module replace it. Reply (platform
   envelope) `result: {pass, expiresIn, wsUrl, role, view, liveStatus, launchedOn, userName, roomKey}`; errors 401
   `RTS_UNAUTHORIZED`, 403 `RTS_FORBIDDEN`, 409 `RTS_SESSION_NOT_LIVE` / `RTS_RUN_ENDED`, 400 `RTS_INVALID_REQUEST`.
2. `wss://host/rts/ws?pass=...`. The pass `{userId, name, role, view, programId, batchId, sessionId, groupId,
   roomKey}` is used up when the socket opens (Redis `GETDEL`, any pod); a missing, used or expired pass gets
   `ERROR UNAUTHORIZED`, then close **4401**, so the client calls #14 again. Identity, room and role come only
   from the pass. roomKey = first 22 characters of base64url(SHA-256(programId|batchId|sessionId|groupId)).
3. Every connection uses a new pass: a reconnect is step 1 again (action JOIN), and the server matches it to the
   same person by user id (same answers, current state).

Demo settings (docker compose): `RTS_AUTH_IDENTITY=demo` takes an unsigned token (alg `none`) with the same claims,
read the same way but not checked (the demo page builds it from the name and role you pick).
`RTS_AUTH_ALLOWED_ORIGINS` limits which web origins may open a socket.

`rts.auth.mode=dev` (`RTS_AUTH_MODE=dev`) is for local and load tests only: identity and room from the URL with no
checks, `ws://host:8080/ws?programId=P1&batchId=B1&sessionId=S1&groupId=grp_A&userId=asha&role=PARTICIPANT|COORDINATOR&name=Asha`
(`&view=STAGE` for Stage View; `roomKey=` or the older `rtsCode=` name the room directly, but then no Kafka events).
The load generator, `scripts/k6-rts-load.js` and the old `?room=&clientId=&role=trainer|learner` form
(`scripts/poc_test.py`, `scripts/pod_load_test.py`) need it.

## Room rules and Kafka events (Protocol §17)

- The room waits in WAITING (the lobby) until the PC sends `START_SESSION` (`rts.room.start-on-pc-join=false`); the
  PC sees learners arrive (`PARTICIPANT_JOINED`). An ENDED room never starts again (Run again is a copy of the group).
- Questions as the deck API returns them: options `[{id, text, imageUrl}]` (2–8), `mode` GRADED (with
  `correctOptionIds`) or POLL; open-ended up to 180 characters, word cloud 3 words of 20. Answers send option ids;
  results count per option id. One answer per learner per question, also when the PC shows it again (Prev).
- No server timer: screens count down from `endsAt`; at 0 the PC's screen sends `STOP_ANSWERS {reason: TIMER}`
  (the first STOP closes it); answers later than `endsAt` + 2 s (`rts.room.late-answer-grace`) are refused.
- Stage View (`view=STAGE`): a read-only coordinator socket; it may send only PING and LEAVE and never counts as a PC.
- Kafka topic `rts.response` (key `programId|batchId|sessionId|groupId`): `RTS_QUESTION_RESPONSES` once per
  question close (all its answers, `isCorrect` for GRADED), then `RTS_SESSION_ENDED`. Each event is kept in Redis
  until Kafka acknowledges it and re-sent in order by any pod (`RoomEvents`). `RTS_KAFKA_ENABLED=false` only logs
  them (docker compose); set `KAFKA_BOOTSTRAP_SERVERS` everywhere else.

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
| `/rts/v1/live-interaction/report/summary` | – | The question cards (JSON): responses, % correct, every option's count and %, every word, open-ended answers |
| `/rts/v1/live-interaction/report/respondents` | `questionId`, `optionId`? or `word`? | "Who responded" (JSON): the learners of the question, option or word, with their answer |
| `/rts/v1/live-interaction/report` | `reportType`: `RESPONDENTS` \| `QUESTION_RESULTS` | That CSV file (`text/csv`, attachment), layout of the sample reports (UTF-8 with BOM) |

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

## Try it with friends

`docker compose up --build -d`, then open `http://<your-ip>:8000` (nginx spreading people over two pods; `:8080`/`:8081` are the pods directly): a page to join as the coordinator or a learner.
Step-by-step test with 10+ people (browser or terminal, laptop or dev): [docs/TESTING-WITH-FRIENDS.md](docs/TESTING-WITH-FRIENDS.md).

## Build, test, run

```bash
docker run -d -p 6379:6379 redis:7       # tests and the service need Redis
mvn clean package                      # runs the tests (whole survey over real sockets, on Redis)
RTS_AUTH_IDENTITY=demo RTS_KAFKA_ENABLED=false POD_NAME=local-1 PORT=8081 \
    java -jar target/cb-ext-rts-service.jar   # Redis on localhost:6379, demo auth, no Kafka
```

`POD_NAME` is only a label for logs and `/stats` (default `local-1`). In Kubernetes it is set from the pod name.

## Measuring one pod

| Endpoint | What |
|---|---|
| `GET /stats` | sockets (open, peak), surveys by status, frames in/out per second, CPU cores used, heap/direct memory, **KB per connection**, fan-out time p50/p95/p99, GC, drops |
| `POST /stats/gc` | full GC, then `/stats` (clean KB-per-connection figure) |
| `GET /actuator/prometheus` | the same as `rts_*` metrics plus JVM metrics, for Grafana |
| log | one `STATS ...` line every 10 s |

Load comes from the client-side load generator in [`loadgen/`](loadgen/README.md), a separate Maven project
(not built by the root pom). `scripts/capacity_ramp.py` steps it up and writes one CSV row per step:

```bash
mvn -f loadgen/pom.xml package
# terminal 1: pod-sized server (1 core, 1.5 GB heap)
RTS_AUTH_MODE=dev POD_NAME=pod-1cpu PORT=8080 taskset -c 0 java -Xmx1500m -jar target/cb-ext-rts-service.jar
# terminal 2: load generator (separate JVM)
java -Xmx6g -jar loadgen/target/cb-ext-rts-loadgen.jar
# terminal 3: ramp (reads the pod's /stats through the load generator)
python3 scripts/capacity_ramp.py --loadgen http://localhost:7017 --ws-url ws://localhost:8080/ws \
    --start 20 --step 30 --max 140 --cpu-limit 1
```

A step fails when: connect failures > 0.5 %, any socket dropped, push → learner p95 > 500 ms, CPU > 80 % of the
limit, heap > 85 %, or a slow client was dropped. One source IP gets about 28k client ports to one address; past
that locally add `--source-ip 127.0.0.1 --source-ip 127.0.0.2 ...`, in Kubernetes see below.

Measured on a laptop (28 Oct 2026), 1 core, 1.5 GB heap, a question every 30 s, MIX types:

| Live sessions × 200 | Sockets | push p95 / p99 | answer p95 | CPU cores | Heap used | Verdict |
|---|---|---|---|---|---|---|
| 140 | 28,000 | 4 / 133 ms | 1 ms | 0.17 | 522 MB | OK |
| 260 | 52,000 | 5 / 238 ms | 2 ms | 0.21 | 1,033 MB | OK |
| 320 | 64,000 | 40 / 378 ms | 68 ms | 0.23 | 1,174 MB | OK, latency rising |
| 380 | 76,000 | 220 / 508 ms | 384 ms | 0.34 | 1,232 MB (85 %) | GC 10 % of time |

Memory, not CPU, is the limit: about 17–20 KB per socket, so heap size decides sessions per pod.

## Load test in the dev cluster

`scripts/dev-loadtest.sh` deploys, next to the real service and never on top of it, a load-test copy of the service
(`cb-ext-rts-service-loadtest`, `RTS_AUTH_MODE=dev`: the load generator connects without join passes), a throwaway
Redis for it, and the load generator; it then runs the test from your machine through one port-forward
(templates in `k8s/loadtest/`). Needs `kubectl` on the dev namespace, `curl`, `python3`; for the image, `mvn` and
`docker` with push rights.

```bash
export NAMESPACE=<dev namespace> REGISTRY=<registry> TAG=<service image tag>
scripts/dev-loadtest.sh build-loadgen      # once: build and push the load generator image
scripts/dev-loadtest.sh deploy             # REPLICAS=1 CPU=1 MEMORY=2Gi by default (per pod, requests == limits)
scripts/dev-loadtest.sh smoke              # 10 surveys x 200 sockets for 5 min, a line every 10 s, PASS / FAIL
scripts/dev-loadtest.sh ramp               # +20 surveys per step until a limit breaks; one CSV row per step
scripts/dev-loadtest.sh cleanup            # removes everything it deployed
```

Every setting is an environment variable (`SESSIONS`, `LEARNERS`, `DURATION`, `START`, `STEP`, `MAX`, `HOLD`,
`REPLICAS`, `REDIS=external` with `REDIS_HOST`/`REDIS_PASSWORD` to load a real Redis, …); `scripts/dev-loadtest.sh`
without arguments lists them. With `LOADGEN_URL`, `WS_URL` and `TARGET_HTTP` it runs against a load generator and a
service on this machine instead (no cluster).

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
| `rts:{code}:names` | hash | learner userId → name, everyone who joined (lobby list, joinedCount) |
| `rts:{code}:conn` | hash | learner userId → open sockets; the 200 cap counts its fields (one atomic script); a hash also tells one tab from two |
| `rts:{code}:pcs` | set | PC (DECK) socket ids; the room pauses only when the last one drops; Stage View is not counted |
| `rts:{code}:qids` | set | questionIds pushed in the room |
| `rts:{code}:q:{questionId}:ans / resp / state / meta` | set / hash / string / hash | who answered this question (any push); their answers for the Kafka event; OPEN / CLOSING / CLOSED; type, mode, pushSeq, pushedOn |
| `rts:{code}:{pushId}:cnt / words / texts` | hash / zset / list | total + count per option id (`c:o1` …); word-cloud counts; open-ended answers (userId, name, text) |
| `rts:{code}:{pushId}:dlv / dlvf` | hash / set | sockets the question was written to (summed over pods); who it failed for |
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
`textAnswers` so far (kept in `rts:{code}:{pushId}:texts`), which otherwise reach the PC only as live events.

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
| `ValidateController`, `SessionAccess`: `DemoSessionAccess`, `JoinPasses` | #14 validate: token, role and live status, one-time pass; the pass is used up when the socket opens (`RtsWebSocketHandler`, close 4401 if not valid) |
| `RoomKeys` | roomKey from the four ids |
| `RoomEvents`, `EventSender`: `KafkaEventSender`, `LogEventSender` | Kafka events per closed question and at the end, through the Redis outbox |
| `rtsapi.events`: `RtsResponseConsumer`, `RtsResponseWriter`; `rtsapi.config.KafkaConsumerConfiguration` | the rts.response consumer: Cassandra writes, failures logged |
| `OriginFilter` | refuses sockets from web origins not in `rts.auth.allowed-origins` |
| `IdentityVerifier`: `JwtIdentityVerifier`, `DemoIdentityVerifier` | who is calling #14 (Keycloak token, or demo) |
| `AuthStore`: `RedisAuthStore` | one-time passes |
| `PodPresence`: `RedisPodPresence` | pod heartbeat and socket records, so a crashed pod's sockets are counted out |
| `SessionView`, `Results`, `RtsError` | state snapshots, result bodies, request errors |
| `Conn` | one socket on this pod with its bounded send queue |
| `Frames` | JSON envelope, serialised once per broadcast |
| `Stats`, `StatsController` | capacity numbers |
| `ShutdownCloser` | closes sockets with 1001 on shutdown |
