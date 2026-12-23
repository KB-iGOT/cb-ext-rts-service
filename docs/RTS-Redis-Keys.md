# RTS: Redis keys, use case by use case

What each step of a live session writes to Redis, with real values captured from a scripted session on local Redis.
This is the layout after the key refactor: `q:{qid}:ans` merged into `resp`; `q:{qid}:state`, `q:{qid}:meta` and
`qids` merged into one `questions` hash; `conn` and `names` merged into one `people` hash; `{pushId}:dlv` / `dlvf`
merged into `cnt`; and the three per-minute rate limits merged into one hash per user.

**In the code.** Every key name is built in one class, `com.igot.cb.redis.RedisKeys`; every Lua script is a file in
`src/main/resources/redis/` (`join.lua`, `submit.lua`, `push.lua`, …), read once by `com.igot.cb.redis.LuaScripts`.
`RedisKeysTest` pins the exact key strings and each script's SHA-1: changing either is a layout change (deploy only
while no survey is live).

**Notation.** `{rk}` is the room key (a 22-character id derived from programId, batchId, sessionId and groupId; in the
capture it was `wuLmSZTuFr6xiKc7njRwjJ`). Every per-survey key is `rts:{rk}:…`; the braces are a Redis Cluster hash
tag, so all of one survey's keys live on one slot and a Lua script can touch them together. `+` = key created,
`~` = key changed, `-` = key deleted. Question JSON (`q`) is shortened to `{…Q1…}`.

Sample people and ids: coordinator `pc-meena`, learners `u-asha` and `u-ravi`, programId `do_1141`, batchId `b4c3e`,
sessionId `do_1142`, groupId (rtsQuestionGroupId) `do_1143`, pod instance `local-1-c2425791`.

---

## Summary: 21 key kinds

| Scope | Key | Type | Expires |
|---|---|---|---|
| Survey | `rts:{rk}:room` | hash | 12 h; 1 h after END |
| Survey | `rts:{rk}:people` | hash | 12 h; 1 h after END |
| Survey | `rts:{rk}:pcs` | set | 12 h; 1 h after END |
| Survey | `rts:{rk}:questions` | hash | 12 h |
| Survey | `rts:{rk}:pending` | zset | 12 h (Kafka outbox, only while Kafka is down) |
| Survey | `rts:{rk}:flushlock` | string | 30 s |
| Question | `rts:{rk}:q:{qid}:resp` | hash | 12 h |
| Question | `rts:{rk}:out:{qid}` / `out:~end` | string | 12 h (Kafka outbox, only while Kafka is down) |
| Push | `rts:{rk}:{pushId}:cnt` | hash | 12 h; 1 h after END |
| Push | `rts:{rk}:{pushId}:words` | zset | 12 h; 1 h after END (WORD_CLOUD only) |
| Push | `rts:{rk}:{pushId}:texts` | list | 12 h; 1 h after END (TEXT only) |
| User / token | `rts:pass:{id}` | string | 60 s, deleted when used |
| User / token | `rts:resume:{token}` | string | up to 4 h (coordinators only) |
| User / token | `rts:pc:{programId}` | string | coordinator cache TTL |
| User / token | `rts:rl:user:{userId}:{window}` | hash | 2 min |
| User / token | `rts:rl:code:{userId}:{rk}` | string | wrong-code lockout |
| Service | `rts:pods` | zset | none (members removed when a pod dies or stops) |
| Service | `rts:pod:{podId}:conns` | hash | 12 h, refreshed by the heartbeat |
| Service | `rts:paused` | zset | none (members removed when the PC returns or the wait ends) |
| Service | `rts:flush` | zset | none (members removed once sent) |

Plus the pub/sub channel `rts:room:{rk}` (not stored): every survey event is published there and each pod with
sockets in the survey writes it to them.

A 14-question survey holds about 35 keys: 5 survey keys (`room`, `people`, `pcs`, `questions`, plus `pending` /
`flushlock` only while Kafka events wait), 1 per question (`resp`), 1 `cnt` per push, plus `words` / `texts` for those
question types.

**The two merged hashes, in short**

```
rts:{rk}:people     u-asha     -> "1|u-asha"      open sockets | name (0 after leaving; kept for the lobby list)
                    u-ravi     -> "0|u-ravi"
                    ~connected -> "1"             learners connected now (the 200 cap); joinedCount = fields - 1

rts:{rk}:questions  Q1:state -> CLOSED   Q1:type -> SINGLE   Q1:mode -> GRADED   Q1:pushSeq -> 1
                    Q1:pushedOn -> 1797233655644   Q1:pushId -> P-1   Q1:q -> {…Q1…}   Q1:shown -> 1   Q1:revealed -> 1
                    Q2:state -> OPEN     Q2:type -> WORD_CLOUD   …                  (one set of fields per question)
```

---

## Background: every pod, every 5 s (heartbeat)

```
~ rts:pods   zset  [local-1-c2425791=1797233658267, pod-a-28a1c1d2=1797233655207, …]   (pod -> last heartbeat ms)
  rts:pod:{local-1-c2425791}:conns   TTL refreshed to 12 h
```

A pod whose score is older than 20 s (`rts.pod.dead-after`) is claimed by another pod (ZREM), which then runs the
leave step for each socket in its `conns` hash (see "Pod crash" below).

---

## 1. #14 validate (REST): LAUNCH by the coordinator, JOIN by a learner

```
+ rts:rl:user:pc-meena:29953894   hash  ttl=120s  {validate=1}
+ rts:pc:do_1141                  string        (coordinators of the program, from cb-ext; cache)
+ rts:pass:b65829b263b14f3d8ff6e1ab0464d595  string ttl=60s
    {"userId":"pc-meena","name":"pc-meena","role":"COORDINATOR","view":"DECK","programId":"do_1141",
     "batchId":"b4c3e","sessionId":"do_1142","groupId":"do_1143","roomKey":null}
+ rts:pass:e4919783a73e470a9be5230dcc292106  string ttl=60s
    {"userId":"u-asha","name":"u-asha","role":"PARTICIPANT","view":"DECK",…same ids…}
```

- The rate-limit hash gets one field per limit: `write` (interaction edits), `validate` (#14), `report` (report reads).
  The window number is `now / 1 min`, so a new hash starts every minute.
- A learner who sends a wrong join code adds `+ rts:rl:code:u-asha:{rk}  string "1"` (lockout after N wrong codes).

## 2. Coordinator's socket opens (`/ws?pass=…`)

```
- rts:pass:b65829b2…                          (one-time: deleted when used)
+ rts:resume:Wg97nDO8KtJ5w_iCYE6s7w  string ttl=4h
    {"pass":{…the coordinator's pass…},"firstIssuedOn":1797233654750}
+ rts:{rk}:room  hash  {programId=do_1141, batchId=b4c3e, sessionId=do_1142, groupId=do_1143}
+ rts:{rk}:pcs   set   [e3f4a9f4-e152-4f17-8f82-e01aa5e75fb3]                      (PC socket id)
+ rts:pod:{local-1-c2425791}:conns  hash
    {e3f4a9f4-…={"code":"{rk}","userId":"pc-meena","name":"pc-meena","coordinator":true,"stage":false}}
```

- The room hash starts with only the four ids (status WAITING = no `status` field yet).
- A **Stage View** socket (projector) is recorded in `pod:…:conns` with `"stage":true` but is not added to `pcs`, so
  it never pauses or resumes the survey.

## 3. Learner joins the lobby

```
- rts:pass:e4919783…
+ rts:{rk}:people  hash  {u-asha=1|u-asha, ~connected=1}   (open sockets|name; ~connected = the 200 cap count)
~ rts:pod:{local-1-c2425791}:conns  + {f6796c3d-…={"userId":"u-asha","coordinator":false,…}}
```

- A **second tab** of the same learner: `u-asha=2|u-asha`, `~connected` stays 1; she is still one learner for the cap.
- Room full: a new learner is refused when `~connected` is already 200.
- Learners get no resume token.

## 4. START_SESSION

```
~ rts:{rk}:room  {…ids…, roomId={rk}, status=LIVE, coordinatorId=pc-meena, pausedAt=0, pushCount=0}
```

## 5. PUSH_QUESTION (Q1, SINGLE, GRADED, timer 30 s)

```
~ rts:{rk}:room  {…, pushCount=1, pushId=P-1, qid=Q1, q={…Q1…}, open=1, endsAt=1797233685644, shown=0, revealed=0}
+ rts:{rk}:questions  hash
    {Q1:state=OPEN, Q1:type=SINGLE, Q1:mode=GRADED, Q1:pushSeq=1, Q1:pushedOn=1797233655644, Q1:pushId=P-1,
     Q1:q={…Q1…}, Q1:shown=0, Q1:revealed=0}
```

- `pushId` is `P-{n}`, counting pushes in the survey. Pushing the same question again gives a new pushId and
  `Q1:pushSeq=2`.
- If another question was still open, the push closes it (see 10).

## 6. Delivery report (PUSH_DELIVERY to the PC, ~2 s after the push)

```
+ rts:{rk}:P-1:cnt  hash  {dlv=1}
```

- `dlv` = sockets the question was written to, summed over all pods.
- A learner it could not be written to adds a field `f:{userId}=1`, e.g. `{dlv=41, f:u-ravi=1}`.

## 7. SUBMIT_ANSWER (asha picks o1)

```
+ rts:{rk}:q:Q1:resp  hash
    {u-asha={"name":"u-asha","answer":{"choice":["o1"]},"isCorrect":true,"answeredOn":1797233655993}}
~ rts:{rk}:P-1:cnt   {total=1, c:o1=1, dlv=1}
```

- `resp` is written with HSETNX: a second answer from asha to Q1 (any push) is refused with `ALREADY_ANSWERED`.
- Too late (after `endsAt` + 2 s grace), stopped, or not the current push: refused, nothing is written.
- MULTI adds one `c:{optionId}` per chosen option.

## 8. STOP_ANSWERS (and the Kafka event)

```
~ rts:{rk}:room       {…, open=0}
~ rts:{rk}:questions  {…, Q1:state=CLOSING}     then, once Kafka acknowledges the event:  Q1:state=CLOSED
```

- Only the pod that moves `Q1:state` from OPEN to CLOSING sends the RTS_QUESTION_RESPONSES event (answers from `resp`,
  type / mode / pushSeq / pushedOn from the `Q1:` fields of `questions`).
- **If Kafka is down**, the event waits in the outbox and a retry loop on every pod sends it later:

```
+ rts:{rk}:out:Q1     string  {"eid":"RTS_QUESTION_RESPONSES","eventId":"…",…the answers…}
+ rts:{rk}:pending    zset    [Q1=1797233656100]          (send order)
+ rts:flush           zset    [{rk}=1797233656100]        (surveys with unsent events)
+ rts:{rk}:flushlock  string  ttl=30s                     (one pod sends at a time)
```

  After the acknowledgement `out:Q1` and its `pending` entry are deleted and `Q1:state` becomes CLOSED. These keys did
  not appear in the capture because Kafka answered at once.

## 9. RESUME_ANSWERS (reopen, timer 15 s)

```
~ rts:{rk}:room       {…, open=1, endsAt=1797233671605}
~ rts:{rk}:questions  {…, Q1:state=OPEN}
```

## 10. SHOW_RESULTS and REVEAL_ANSWER

```
SHOW_RESULTS:   ~ rts:{rk}:room {…, shown=1}       ~ rts:{rk}:questions {…, Q1:shown=1}
REVEAL_ANSWER:  ~ rts:{rk}:room {…, revealed=1}    ~ rts:{rk}:questions {…, Q1:revealed=1}
```

The `questions` copy is what the PC's question history shows after a refresh (one HGETALL for all questions).

## 11. Word cloud question (Q2) and an answer

```
~ rts:{rk}:room  {…, pushCount=2, pushId=P-2, qid=Q2, q={…Q2…}, open=1, endsAt=, shown=0, revealed=0}
~ rts:{rk}:questions  {…Q1 fields…, Q2:state=OPEN, Q2:type=WORD_CLOUD, Q2:mode=POLL, Q2:pushSeq=1, Q2:pushId=P-2, …}
+ rts:{rk}:P-2:cnt    {dlv=1, total=1, w:great=Great, w:fun=fun}   (w:{key} = the word as first written)
+ rts:{rk}:P-2:words  zset  [fun=1, great=1]           (key -> count: case and extra spaces ignored; top words shown)
+ rts:{rk}:q:Q2:resp  {u-asha={"answer":{"words":["Great","fun"]},"isCorrect":null,…}}
```

## 12. Next push closes the open question; open-ended question (Q3) and an answer

```
~ rts:{rk}:questions  {…, Q2:state=CLOSED, Q3:state=OPEN, Q3:type=TEXT, Q3:mode=POLL, Q3:pushId=P-3, …}
                                                       (Q2 closed by the next push; Kafka event as in 8)
~ rts:{rk}:room       {…, pushCount=3, pushId=P-3, qid=Q3, …}
+ rts:{rk}:P-3:cnt    {dlv=1}
then SUBMIT_ANSWER:
~ rts:{rk}:P-3:cnt    {dlv=1, total=1}
+ rts:{rk}:P-3:texts  list  [{"userId":"u-asha","name":"u-asha","text":"Very useful"}]
+ rts:{rk}:q:Q3:resp  {u-asha={"answer":{"text":"Very useful"},…}}
```

## 13. A learner joins late, then sends LEAVE (or closes the tab)

```
join:   ~ rts:{rk}:people {u-asha=1|u-asha, u-ravi=1|u-ravi, ~connected=2}    ~ pod:…:conns +socket
leave:  ~ rts:{rk}:people {u-asha=1|u-asha, u-ravi=0|u-ravi, ~connected=1}    ~ pod:…:conns -socket
```

ravi stays listed with 0 sockets (lobby list shows him offline; joinedCount still counts him). With two tabs open,
closing one only lowers his count (`2|u-ravi` -> `1|u-ravi`) and `~connected` does not change.

## 14. Coordinator's socket is lost (page refresh, network): PAUSED

```
- rts:{rk}:pcs                                         (last PC socket gone)
~ rts:{rk}:room   {…, status=PAUSED, pausedAt=1797233659254}
~ rts:paused      [{rk}=1797233659254, …]
~ rts:pod:{local-1-c2425791}:conns   -PC socket
  rts:resume:Wg97…  kept for the PC wait + 30 s, so the portal can reconnect without #14
```

A clean close (LEAVE) deletes the resume token instead.

## 15. Coordinator back (resume token or a new #14 pass): LIVE again

```
+ rts:{rk}:pcs    [e8165bc6-3712-4f23-a03c-234719a6f75a]
~ rts:{rk}:room   {…, status=LIVE, pausedAt=0}
+ rts:resume:xLELQedh3tDRsrIXCqTARQ  ttl=4h           (a new token for the new socket)
~ rts:pod:{local-1-c2425791}:conns   +PC socket
```

The `rts:paused` entry is left behind; the sweeper drops it, because it only ends a survey whose pause matches.

## 16. PC wait runs out (coordinator does not return within `rts.room.pc-wait-timeout`, 5 min)

Any pod's sweeper takes the entry from `rts:paused` and ends the survey with reason COORDINATOR_TIMEOUT: same writes
as END below.

## 17. END_SESSION

```
~ rts:{rk}:room  {…, status=ENDED, open=0}            ttl -> 1 h
~ rts:{rk}:questions  {…, Q3:state=CLOSED}          (the open question is closed: Kafka event as in 8)
  rts:{rk}:people, pcs, P-n:cnt, P-n:words, P-n:texts      ttl -> 1 h
  rts:{rk}:questions, q:*:resp, pending, out:*            keep 12 h (the outbox may still need them)
+ (Kafka down only) rts:{rk}:out:~end  RTS_SESSION_ENDED event with joinedCount = learners in people
~ rts:{rk}:people   every learner -> 0|name, ~connected=0, as their sockets close
```

## 18. Pod crash

A pod that stops heartbeating for 20 s:

```
- rts:pods member pod-a-28a1c1d2                       (ZREM by the sweeping pod: claims it)
~ rts:pod:{pod-a-28a1c1d2}:conns   each socket HDEL'd by the sweeper, which runs that socket's leave
                                   (same writes as 13 for a learner, 14 for the last PC socket)
```

---

## What is not in Redis

- Reports (summary, who responded, CSV) read Cassandra (`rts_response`), not Redis.
- Interactions (question groups) are in Cassandra and Elasticsearch.
- The join code, launch status and run history are in Cassandra (`rts_session_link`).
