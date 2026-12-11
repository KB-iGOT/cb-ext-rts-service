# RTS (cb-ext-rts-service) – Load Testing: Approaches, Findings and Proposals

> **Note (Dec 2026):** these runs used the service's former demo identity (`rts.auth.identity=demo`), dev
> connection mode (`rts.auth.mode=dev`) and the `loadgen/` client. Those modes and tools have since been removed:
> every socket now opens only with a one-time pass from #14 validate and a Keycloak token. The results below are kept
> as measured; a new load test needs real tokens and real program, batch and group rows.

| | |
|---|---|
| Status | Draft for review (before Confluence) |
| Environment tested | DEV (`dev` namespace, GKE `kb-dev-gke`), client from UAT jumphost and from inside the DEV cluster |
| Test dates | 2026-11-27 – 2026-12-01 |
| Service build | cb-ext-rts-service POC (`5bdb8fd5c7` ReplicaSet in DEV) |
| Load tool | `cb-ext-rts-client` (Rust, separate repository) |

---

## 1. Purpose

1. Find how many concurrent surveys (1 PC + up to 200 learners each) the RTS service can carry, **per pod** and with the **current DEV setup (2 pods, shared Redis)**.
2. Find what limits it (pod CPU, pod memory, Redis, network / load balancer) and what it costs in Redis.
3. Find and fix anything that makes WebSocket sessions drop.

---

## 2. System under test

### 2.1 Request path

```
Browser / client
  │ https://portal.dev.karmayogibharat.net/rts/ws
  ▼
GCP Global External Application LB (34.160.108.105)    ← URL map → backend service (timeout 90 s)
  ▼
Internal L4 LB (Service nginx-public-ingress, networking.gke.io/load-balancer-type: Internal)
  ▼
nginx-public-ingress pods (TLS end, limit_conn 400 per IP, /rts/ws timeouts 3600 s)
  ▼
cb-ext-rts-service (2 pods)  ──►  shared Redis (VM kb-dev-kp-p1, Redis 6.2.5)
```

`/rts/ws` and `/rts/` go from nginx straight to `cb-ext-rts-service` (not through Kong).

### 2.2 Configuration during the tests

| Item | Value |
|---|---|
| RTS pods | 2 replicas, Service `sessionAffinity: None` |
| Pod JVM heap max | **580 MB** (seen in `/stats`; container memory ~845 Mi under load) – limit/`JAVA_OPTIONS` to be confirmed |
| Learners per survey | `rts.room.max-participants=200` (the PC is not counted) |
| Server WebSocket ping / idle close | 20 s / 50 s |
| Redis command timeout | `spring.data.redis.timeout=2s` (application.properties default; not overridden in the DEV Helm env file) |
| Redis | shared iGOT Redis 6.2.5, `maxmemory 4 GB`, `noeviction`, `maxclients 10000` |
| Redis baseline (no RTS load) | ~215 MB used, ~2,450 clients, ~4,000–4,700 ops/s (other services) |
| Auth in DEV | `mode=pass`, `identity=demo` (no Keycloak token needed; first PC claims a code) |

---

## 3. Load tool: cb-ext-rts-client (Rust)

A static Linux binary (`dist/rts-client`, musl, ~5.7 MB) that behaves like real PCs and learners: it gets a join pass (`POST /rts/v1/join`), opens the WebSocket, the PC pushes questions, learners answer, and both reconnect with a new pass after a drop.

| Feature | Option |
|---|---|
| Many surveys in one process | `swarm --code X --sessions N --learners M` (codes `X-1 … X-N`) |
| Question rhythm | `--pc-every S` (PC pushes a question every S seconds) |
| Run length / connect pace | `--duration S`, `--connect-rate N/s` |
| App-level heartbeat | `--heartbeat S` (sends `PING`, server answers `PONG`; default 5 s, 0 = off) |
| Bypass DNS / LB | `--resolve HOST:PORT:IP` (like curl), `-k` to accept the node certificate |
| Stats line (every 10 s) | PCs (failed, rejoined), connected, joins (failed, reconnects), questions, answers recorded / not, push delay p50 / p95 |
| Failure reasons | printed every 30 s and at the end ("why joins failed / connections dropped") |
| Low `ulimit -n` hosts | `swarm-many.sh start/status/stop` splits the load over several processes |

Learners answer **0.3–2.5 s** after each question (fixed in the client today). This is a worst case: real learners spread answers over 10–30 s.

Server changes made for the tests:
- App-level heartbeat: `PING` → `PONG` handled for learners and PCs (`SessionManager`), test `appHeartbeatIsAnsweredWithPongByLearnerAndPc`, browser demo page pings every 20 s, protocol doc §6.10.

---

## 4. Approaches and findings

### 4.1 Approach A – Public URL from the UAT jumphost

```
UAT jumphost (10.175.4.7) ──► https://portal.dev.karmayogibharat.net/rts ──► LB ──► nginx ──► RTS
```

Runs of 100–300 surveys (`swarm --sessions`, `swarm-many.sh`).

| Observation | Cause found |
|---|---|
| `502 Bad Gateway` on connect, many failed joins (e.g. ~530 connected, ~14,800 failed joins) | nginx `limit_conn limitbyaddr 400` per client IP; the jumphost is one IP |
| Every connection (learners and PCs) cut after **~90 s**, also when idle, error `peer closed connection without sending TLS close_notify` | Connection closed **before nginx** (no TLS close from nginx) – see 4.2–4.4 |
| PC drops → survey paused (`Coordinator … lost … survey paused`), then PC rejoin | Same 90 s cut |
| Jumphost limits | `ulimit -n 1024`, one source IP (~28k ports per destination), shared machine |

**Conclusion:** from one machine on the public URL the test measures the jumphost, nginx's per-IP limit and the LB – not RTS.

### 4.2 Approach B – App-level heartbeat (client PING every 5 s)

Added `PING`/`PONG` to the server and `--heartbeat` to the client so the connection is never idle.

**Result:** connections still cut at ~90 s. **The cut is not an idle timeout**; something closes connections at a fixed age.

### 4.3 Approach C – Bypass the cloud LB (node port, `--resolve`)

```
~/rts-client --server https://portal.dev.karmayogibharat.net:31390/rts \
  --resolve portal.dev.karmayogibharat.net:31390:<node-ip> -k swarm ...
```

Client → node port 31390 → nginx → RTS, skipping the Google LB.

**Result:** connections stay up past 90 s. **The Google LB is the cause of the cut.**

### 4.4 Identifying the LB

- `portal.dev.karmayogibharat.net` → `34.160.108.105` = **GCP Global External Application LB** (HTTP(S) proxy).
- `nginx-public-ingress` Service is only an **internal** L4 LB (`networking.gke.io/load-balancer-type: Internal`).
- On the Global External Application LB, the **backend service timeout is the maximum lifetime of a WebSocket**, idle or not. DEV's is ~90 s → every socket is closed at ~90 s.
- nginx has no `set_real_ip_from` / `real_ip_header`, and `limit_conn_zone $binary_remote_addr` → behind the Google LB the 400-connection limit counts **per Google proxy IP**, shared by many users.

### 4.5 Approach D – Inside the DEV cluster (pods → RTS Service directly)

To measure RTS and Redis without the LB/nginx limits:

```
client pods rts-load-a / rts-load-b (debian:12-slim + rts-client, namespace dev)
  ──► http://cb-ext-rts-service (ClusterIP)  ──► 2 RTS pods ──► shared Redis
```

- Two client pods (one IP gives ~28k connections to one destination).
- Each step: same `swarm` in both pods, `--learners 200 --pc-every 30 --duration 420 --connect-rate 300 --heartbeat 20`, codes `A<time>` / `B<time>`.
- Planned ramp: 10 → 25 → 50 → 75 → 100 → 150 → 200 → 250 surveys.

Monitoring:

| What | How |
|---|---|
| Each RTS pod (every 10 s) | `rts-pod-watch.sh`: pod `GET /stats` (sockets, live surveys, CPU cores, heap, KB/socket, fan-out p95, GC ms/s, slowDropped, unexpectedCloses) + `kubectl top pod` |
| Redis usage (every 10 s, on kb-dev-kp-p1) | `used_memory`, `instantaneous_ops_per_sec`, `connected_clients`, count of `rts:*` keys |
| Redis latency | `redis-cli --latency-history` on the Redis VM |
| Redis after the run | `INFO commandstats`, `SLOWLOG GET`, `INFO cpu` |
| Errors | client "why joins failed" summary; pod logs (`Redis command timed out`, `Join pass check failed`) |

### 4.6 Results of approach D (2026-12-01)

**Step at 100 surveys × 200 learners (~20,100 sockets, ~10,000 per pod):**

| Metric | Pod b4lr7 | Pod rldpz |
|---|---|---|
| Sockets | 10,009 | 10,091 |
| CPU (`/stats` / `kubectl top`) | 0.41 cores / 138m | 0.06 cores / 160m |
| GC | 36.7 ms/s | 3.9 ms/s |
| Heap used / max | 432 / 580 MB (75 %) | 436 / 580 MB (75 %) |
| Heap per socket | ~45 KB | ~45.6 KB |
| Container memory | 845 Mi | 847 Mi |
| Fan-out p95 | 0.02 ms | 0.03 ms |
| `Redis command timed out` (30 min) | **28,350** | **28,270** |
| First timeout (UTC) | 13:20:57 | 13:22:29 |
| unexpectedCloses during the run | ~+12,000 | ~+12,000 |

Nodes: 9 % and 5 % CPU.

**Redis during the run:**

| Metric | Value |
|---|---|
| ops/s | ~4,500 between questions; **bursts of 20k–108k ops/s** right after each question push (every 30–60 s) |
| Memory | 215 MB → 333 MB (+118 MB) |
| `rts:*` keys | +~400 per question round (100 surveys × 4 keys per question) |
| Latency on the Redis VM (PING) | min 0 / max 2 / avg 0.09 ms – Redis itself never blocked |
| SLOWLOG | no entries from the test (only older `KEYS *` / `SCAN COUNT 10000000` from other clients) |
| Most expensive command | `EVALSHA` (RTS Lua scripts), avg 69 µs per call |
| Connections | stayed ~2,504 (RTS uses a few per pod) |

**Client errors:** `close 4401 UNAUTHORIZED`, `close 1011 TRY_AGAIN`, `SUBMIT_ANSWER … QueryTimeoutException: Redis command timed out`.

### 4.7 Analysis

1. **4401 and 1011 are Redis timeouts, not auth problems.** A pass check (`GETDEL`) that fails is treated as "no pass" → 4401; a failed join/state read → 1011; a failed answer → `TRY_AGAIN`.
2. **RTS pods are not the bottleneck at 10k sockets/pod**: CPU < 0.5 core, GC low, fan-out < 1 ms.
3. **The bottleneck is the shared Redis during answer bursts.** One answer = one Lua script (~8–10 Redis commands, ~70 µs). 20,000 learners answering within ~2 s ≈ 10,000 answers/s ≈ 1.4 s of Redis work in ~2 s on Redis's single thread, while it also serves ~2,500 other clients. Each RTS pod sends all commands over one connection, so its queue grows and the tail waits > 2 s → timeouts. A local `PING` stays fast because Redis serves clients in turns.
4. **Timeouts feed themselves:** timeout → drop → reconnect (new pass, join) → more Redis commands.
5. **Pod memory limit:** ~45 KB heap per socket and a 580 MB heap → about **11,000 sockets per pod** at 85 % heap. The test reached 75 %.
6. **The test is harsher than real use** (everyone answers within 2.5 s).

### 4.8 Capacity so far

| | Result |
|---|---|
| Breaks at | 100 surveys × 200 learners (20k learners) answering within ~2 s on the shared Redis |
| Limit hit | shared Redis throughput in answer bursts (2 s command timeout) |
| Per-pod limit (heap) | ~11,000 sockets per pod with the 580 MB heap |
| Last clean step | **TBD** (confirm 50 / 75-survey step logs) |
| Redis memory per question | ~100 KB per survey of 200 learners, kept 12 h (1 h after the survey ends) |

### 4.9 Single-pod active test – run to break (2026-12-04)

**Setup**

| Item | Value |
|---|---|
| Target | One separate RTS pod, `cb-ext-rts-loadtest` (copy of the DEV deployment, own label so the Service sends it no real traffic), same image, same limits: 1 CPU, 1 Gi memory, `-Xmx600m` (heap max 580 MB) |
| Auth on that pod only | `rts.auth.identity=demo`, `rts.auth.dev-claim-coordinator=true` (pod env overrides; the DEV config map unchanged) |
| Redis | The shared DEV Redis on kb-dev-kp-p1 (Redis 6.2.5) |
| Clients | Two client pods (`rts-load-a`, `rts-load-b`) running the Rust client straight to the pod IP (no LB / nginx) |
| Join flow | #14 validate (`/rtsapi/v1/program/rts-loadtest/batch/rts-loadtest/session/<code>/groups/g1/validate`): PC `LAUNCH`, learners `JOIN`, then `/ws?pass=…`; PC sends `START_SESSION` |
| One step (`add`) | 2 × 5 surveys × (200 learners + 1 PC) = 2,010 connections, about every 5 min |
| Activity | Heartbeat every 20 s; each PC pushes a question every 40 s (single choice → word cloud → text, results shown before the next); **every learner answers 5–30 s after a question** (realistic profile, `--think-min 5 --think-max 30`) |
| Monitors | Pod `/stats` + `kubectl top` + `Redis command timed out` count every 10 s; Redis `INFO` every 10 s (CPU, ops/s, Lua calls/s); client totals every 30 s |

**Per step** (pod: `rec` ~3 min after each step; Redis: shared DEV Redis incl. other services' ~4,000–4,700 ops/s, lines nearest in time)

| Step | Learners (surveys) | Sockets | Heap after GC (of 580 MB) | Redis CPU | Redis ops/s | Lua calls/s | Redis memory |
|---|---|---|---|---|---|---|---|
| 0 | 0 | 0 | 25 MB | – | ~4,000–4,700 (earlier idle) | – | 215 MB (before any test) |
| 1 | 2,000 (10) | 2,010 | 70 MB | – | – | – | – |
| 2 | 4,000 (20) | 4,020 | 106–116 MB | – | – | – | – |
| 3 | 6,000 (30) | 6,030 | 156–160 MB | 0.12 | ~5,000 | 72 | 259 MB |
| 4 | 8,000 (40) | 8,040 | 191 MB | – | – | – | – |
| 5 | 10,000 (50) | 10,050 | 252 MB | 0.14 | 7,286 | 238 | 342 MB |
| 6 | 12,000 (60) | 12,060 | 294 MB | 0.14 | 8,586 | 294 | 387 MB |
| 7 | 14,000 (70) | 14,070 | 319 → 338 MB (10 min later) | 0.15–0.16 | 9,917–10,798 | 415–465 | 452–539 MB |
| 8–9 | 16,000–18,000 | – | – | 0.15–0.16 | 11,796–12,285 | 498–553 | 633–742 MB |
| 10 | 20,000 (100) | 20,100 | 447 MB | 0.17 | 12,714 | 589 | 994 MB |
| **11 (last healthy)** | **22,000 (110)** | **22,110** | **488 MB (84 %)** | 0.16–0.17 | 8,850–17,061 (answer waves) | 500–635 | 1.15 GB |
| 12 (break) | ~23,500 (120) | 23,501 | 535 MB (not after GC), GC 495 ms/s | 0.15 | 4,986–14,583 | 560–640 | 1.19 GB |
| after the restart | reconnect storm | 0 → 1,044 | – | **0.27** | 15,889 | **1,430** | 1.19 GB, `rts:*` keys +4,000–8,000 per 13 s |

All steps up to 11: joins failed 0, reconnects 0, answers not recorded 0.

**Pod memory:** heap after GC ≈ 25 MB + **~21 KB per connection** (linear from 2,000 to 22,000: (488 − 25) MB / 22,110), the same as the idle test (~21 KB) – active surveys add little. A small rise at constant sockets (step 7: +19 MB in 10 min) is worth watching in the re-run (Kafka backlog or answer state).

**Redis cost of the realistic profile (answers 5–30 s):** at 22,000 learners RTS added only ~**0.05–0.07 cores**, ~**8,000 ops/s** and ~**600 Lua calls/s** (≈ 550 answers/s + live stats) to the shared Redis; Redis CPU never passed 0.17 before the crash. Redis memory grew ~**10 MB/min** at 20,000 learners (Kafka outbox backlog + kept answers, see below).

**After the crash (clients left running until ~12:35):** the pod came back and settled at ~15,300 sockets (heap after GC ~360 MB); 40 of 120 PCs gave up (10 failed rejoins), their surveys ended, and their ~8,000 learners kept retrying validate every ~2 s: **9.7 million failed joins**, 71,339 reconnects, 28,898 answers not recorded. Each refused validate still runs a Redis Lua check, hence Lua calls at 2–3× normal right after the restart. Real browsers retrying an ended survey would do the same: the UI must stop on `RTS_RUN_ENDED`, and validate needs a rate limit (see P13).

**What happened at the break (step 12: 120 surveys, ~24,000 learners)**

| Time | What the monitor shows | Meaning |
|---|---|---|
| 11:08:14 | **heap 535/580 MB**, **gc 495 ms/s**, **cpu 1.0**, container **955Mi of 1Gi**, `redisTimeouts` **3,721** in 10 s, `unexpectedCloses` 620 | Heap almost full. The JVM spent half of every second cleaning memory, so the one CPU core was maxed. Redis replies couldn't be handled in time, so commands timed out after 2 s |
| 11:08:24–35 | `no /stats` | The pod stopped answering. **Confirmed OOMKilled**: `Last State: Terminated, Reason: OOMKilled, Exit Code 137`, finished 11:08:22 IST after running since 09:12:29 (`Restart Count: 1`) |
| 11:09:01 | sockets **0**, peak 0, memory 225Mi | A **new** JVM started: the container restarted, so all 23,500 connections were dropped |
| 11:09:21–33 | sockets 622 → 1,044, cpu 1.0 | The clients are **reconnecting all at once** (a reconnect storm) into the fresh pod |

The Redis timeouts at the break were caused by the pod (CPU taken by GC, so Redis replies could not be processed within 2 s), not by Redis. To confirm: Redis CPU in the same minute (TBD).

**Early result**

| | Value |
|---|---|
| **Broke at** | ~23,500 connections (step 12, 120 surveys): heap full, GC took the CPU, container hit 1 GiB, **OOMKilled** (exit 137) and restarted |
| **Last healthy step** | **22,000 learners (110 surveys, 22,110 sockets)** at 11:02:53: no failed joins, no reconnects, no answer lost, but heap after GC already **84 %** (no margin) |
| **Planning figure per pod (current 1 Gi / `-Xmx600m`)** | **~15,000–16,000 learners (75–80 surveys)**: heap after GC ≤ ~65 %, leaving room for GC, bursts and reconnects |
| **Memory per active connection** | ~23 KB at 22k sockets (28 KB at 6k: fixed overhead spread over fewer sockets) |
| **What limited it** | **The pod's memory (heap / 1 GB container)**, then CPU through GC. Not Redis |
| **Side effect of a crash** | All 23,500 users dropped at once, then a reconnect storm on the restarted pod. This is why the planning number must stay well below the break point |

Times are IST. In the crashed JVM's log: 12,949 `Redis command timed out` lines, the `Join pass check failed` ones at 11:06–11:07 (1–2 min before the OOMKill), i.e. a consequence of the memory/GC state, not the cause.

**Separate finding: Kafka topic `rts.response` missing in DEV → backlog in the shared Redis**

The server sends one Kafka event per closed question (all its answers) through a Redis outbox (`rts:{room}:out:{questionId}`, list `rts:flush`); an event is deleted and the question marked closed only after Kafka acknowledges. The topic does not exist in DEV (`TimeoutException: Topic rts.response not present in metadata after 2000 ms`, 226× in the crashed pod's log), so nothing was ever acknowledged:

| After ~2 h of this test | Value |
|---|---|
| Rooms with unsent events (`ZCARD rts:flush`) | 152 (every room of the tests) |
| Unsent events | 23,368, ~31 KB each (one question × 200 answers) ≈ **707 MB** |
| Shared Redis memory | **215 MB → 1.61 GB** (limit 4 GB, `noeviction`: at 4 GB writes of **every** DEV service fail) |
| Clears by itself | Only at key expiry: up to 12 h |

Not the cause of the pod crash: the backlog lives in Redis; in the pod only events being retried are held (memory per connection at the break, ~23 KB, is close to the idle 21 KB). With Kafka working, the outbox events are deleted within seconds; answers and room data are still kept until the room expires (12 h, 1 h after the end), about half of the growth above. The same backlog builds for real DEV surveys on the normal RTS pods.

Still to add: a re-run with Kafka working (or `RTS_KAFKA_ENABLED=false` on the load-test pod) plus a worst-case run (answers in 0.3–2.5 s) for comparison.

---

## 5. Proposals

| # | Proposal | Fixes | Where / who | Status |
|---|---|---|---|---|
| P1 | **Separate GCP backend service for `/rts/ws`** with `timeoutSec=3600` (URL map path rule `/rts/ws`, `/rts/ws/*`); all other paths keep 90 s | 90 s WebSocket cut | GCP URL map (Terraform / console) – DevOps | Requested |
| P2 | **nginx real client IP** (`set_real_ip_from 130.211.0.0/22; set_real_ip_from 35.191.0.0/16; real_ip_header X-Forwarded-For; real_ip_recursive on;`) and a higher `limit_conn` for `/rts/ws` | 400-connection limit counted per Google proxy IP; offices behind one NAT IP | `nginx-public-ingress/values.j2` – DevOps | Proposed |
| P3 | **Redis timeout 2 s → 5 s**: `spring.data.redis.timeout={{ cb_ext_rts_redis_timeout \| default('5s') }}` in `cb-ext-rts-service-env.j2` (quick test: `kubectl set env deploy/cb-ext-rts-service SPRING_DATA_REDIS_TIMEOUT=5s`) | Short bursts become small delays instead of failures + reconnect storms | sunbird-devops Helm env file | Proposed |
| P4 | **JVM heap**: confirm pod memory limit and set `JAVA_OPTIONS=-XX:MaxRAMPercentage=75` (2 Gi limit → ~1.5 GB heap, ~2.5× sockets per pod) | 580 MB heap caps a pod at ~11k sockets | Helm chart deployment | To check |
| P5 | **Batch answers in the server**: each pod collects answers ~100 ms and records them with one Lua call per survey | Cuts Redis work in bursts ~5–10× | cb-ext-rts-service code | Proposed |
| P6 | **Dedicated Redis for RTS in production** (Memorystore / Redis 7, same region as GKE, with replica), unless the realistic test shows the shared Redis has ample headroom | Isolates RTS bursts from other services and vice versa | Infra decision | To decide after P8 |
| P7 | **Client: configurable answer timing** (`--think-min` / `--think-max`) | Lets us test realistic (5–20 s) and worst-case (0.3–2.5 s) answering | cb-ext-rts-client | Done (2026-12-03); used in 4.9 |
| P8 | **Re-run the in-cluster ramp** after P3 (+P4) with both answer profiles | Real capacity numbers | QA / dev | Next |
| P9 | Production heartbeat **20–25 s** (not 5 s) once P1 is live | Avoids ~12k extra msgs/s at 60k sockets | Client / UI | Proposed |
| P11 | **Kafka backlog safety**: create topic `rts.response` in every environment (missing in DEV); alert when `ZCARD rts:flush` or `rts:*:out:*` grows; cap the outbox (e.g. stop keeping answers in the event after N MB / N hours, or keep the outbox outside the shared Redis); limit retries held in the pod | A Kafka outage or missing topic fills the shared Redis (31 KB per question per 200 learners; +1.4 GB in 2 h of the 4.9 test; ~1.8 GB/h at 1,000 surveys) | DevOps (topic, alert) + cb-ext-rts-service code | Proposed |
| P12 | **Pod memory**: raise container limit and heap together (e.g. 2 Gi + `-Xmx1200m -XX:+ExitOnOutOfMemoryError`, requests = limits) and re-run 4.9 | The pod is OOMKilled at ~23.5k connections with 1 Gi / `-Xmx600m`; raising only `-Xmx` makes it worse | Helm values (`cb_ext_rts_mem_limit`, `cb_ext_rts_java_mem_limit`) | Proposed |
| P13 | **Stop retry storms**: client (UI and app) stops reconnecting on `RTS_RUN_ENDED` / `RTS_FORBIDDEN` and backs off (2 s → 30 s with jitter) on other failures; rate-limit validate per user | After the 4.9 crash, ~8,000 learners of ended surveys made 9.7 M failed validate calls in ~1.5 h | UI / app + cb-ext-rts-service | Proposed |
| P10 | Report other clients running `KEYS *` and `SCAN … COUNT 10000000` on the shared Redis | These block Redis for all services (tens of ms each) | Owners of those services | To raise |

Decision rule for P6: keep the shared Redis if, at the target load with realistic answering, RTS peaks stay well below ~20–30k ops/s, RTS memory stays in the hundreds of MB, and Redis latency measured **from inside the cluster** stays ~1 ms; otherwise use a dedicated Redis. Switching needs only `REDIS_HOST` / `REDIS_PORT` / `REDIS_PASSWORD` (no code change).

---

## 6. Next test plan (after P3, optionally P4)

1. Two client pods in `dev`; monitors as in 4.5; Redis latency also measured **from a pod** (`kubectl run redis-ping --image=redis:7 -- redis-cli -h <redis> --latency-history -i 5`).
2. Ramp per step (7 min each, 1 min pause): 10, 25, 50, 75, 100, 150, 200, 250 surveys × 200 learners.
3. Two runs: **worst case** (answers in 0.3–2.5 s) and **realistic** (answers in 5–20 s, after P7).
4. Stop at the first step with any of:
   - client: failed joins, reconnects, PC rejoins, answers not recorded, push p95 > 500 ms;
   - RTS pod: CPU ≥ 80 % of limit, heap > 85 %, GC > 100 ms/s, restart / OOMKilled;
   - Redis: latency avg > 2–3 ms or max > 50 ms (stop at once – shared with other services).
5. Record per step:

| Surveys | Sockets | Joins failed | Reconnects | Push p95 | CPU per pod | Heap per pod | Redis peak ops/s | Redis mem | Redis latency avg/max (pod) | OK? |
|---|---|---|---|---|---|---|---|---|---|---|

6. Public-path check after P1 + P2: a moderate run (a few hundred to ~1,000 sockets) from the UAT jumphost through `https://portal.dev.karmayogibharat.net/rts` for > 15 min with zero reconnects.

---

## Appendix A – Commands

**Client pods (DEV jumphost, as root):**
```bash
kubectl run rts-load-a -n dev --image=debian:12-slim --restart=Never --command -- sleep infinity
kubectl run rts-load-b -n dev --image=debian:12-slim --restart=Never --command -- sleep infinity
kubectl cp /home/ramyar/rts-client dev/rts-load-a:/rts-client
kubectl cp /home/ramyar/rts-client dev/rts-load-b:/rts-client
```

**One step (in each client pod, A/B prefix):**
```bash
/rts-client --server http://cb-ext-rts-service --heartbeat 20 swarm --code A$(date +%H%M) \
  --sessions 50 --learners 200 --pc-every 30 --duration 420 --connect-rate 300 | tee step5-a.log
```

**Stop clients (slim image has no pkill):**
```bash
for c in a b; do kubectl exec rts-load-$c -n dev -- sh -c 'for p in /proc/[0-9]*; do n=${p#/proc/}; [ "$n" != "$$" ] && grep -q "/rts-client" $p/cmdline 2>/dev/null && kill $n; done'; done
```

**Redis (on kb-dev-kp-p1):**
```bash
redis-cli info memory | grep -E "used_memory_human|maxmemory_human|maxmemory_policy"
redis-cli --latency-history -i 10
redis-cli info commandstats | tr ':,' '  ' | awk '{print $1,$2,$3,$4}' | sed 's/calls=//;s/usec=//;s/usec_per_call=//' | sort -k3 -rn | head -15
redis-cli --scan --pattern 'rts:*' | wc -l
```

**Timeouts per pod:**
```bash
for p in $(kubectl get pod -n dev -l app=cb-ext-rts-service -o name); do echo "$p $(kubectl logs -n dev $p --since=30m | grep -c 'Redis command timed out')"; done
```

**Cleanup:**
```bash
kubectl delete pod rts-load-a rts-load-b -n dev
```

## Appendix B – RTS keys in Redis

| Key | Type | Content |
|---|---|---|
| `rts:{CODE}:room` | hash | survey state (status, current question, …) |
| `rts:{CODE}:conn`, `:names`, `:pcs`, `:roster` | hash / set | connected learners, names, PC, allowed roster |
| `rts:{CODE}:<pushId>:ans` / `:cnt` / `:words` / `:texts` | set / hash / zset / list | answers and counts per question |
| `rts:pass:<id>` | string | single-use join pass (60 s) |
| `rts:pods` | zset | live RTS pods, score = last heartbeat (ms) |
| `rts:paused` | zset | paused surveys, score = paused-at (ms) |
| `rts:pod:{podId}:conns` | hash | sockets held by that pod |
| channel `rts:room:{CODE}` | pub/sub | messages between pods |

TTL: 12 h while a survey runs, 1 h after it ends.
