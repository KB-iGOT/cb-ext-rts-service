# cb-ext-rts-loadgen

Client side of the cb-ext-rts-service load test. It simulates surveys: each survey is 1 PC + N learners, every
one its own WebSocket. The PC joins (which starts the session), pushes a question every `questionIntervalSec`,
stops answers after `answerWindowSec` and shows results; learners answer after a random think time. The number of
surveys and every timing can be changed while it runs.

Separate Maven project: the root `pom.xml` does not build it, so the service's Jenkins build is unchanged.

```bash
mvn -f loadgen/pom.xml package
java -Xmx6g -jar loadgen/target/cb-ext-rts-loadgen.jar          # port 7017 (PORT to change)
```

| Call | What it does |
|---|---|
| `POST /loadtest/start` | start a run; JSON body, every field optional (defaults: `ws://localhost:8080/ws`, 10 surveys × 199 learners) |
| `PUT /loadtest/sessions/{n}` | change the number of surveys while running |
| `PATCH /loadtest/config` | change any setting while running |
| `POST /loadtest/stop` | end every survey, close all sockets |
| `GET /loadtest/status` | sockets, questions sent/received, answers recorded/not, latency p50/p95/p99 (last ~minute) |
| `GET /loadtest/target-stats` | the server's `GET /stats`, fetched by the load generator (one port-forward is enough) |
| `/loadtest.html` | dashboard |

`scripts/capacity_ramp.py` (repo root) drives this API step by step and writes one CSV row per step.

Body fields of `/loadtest/start`: `targetWsUrl` (one URL, or several comma-separated), `targetHttpUrl` (for
`/stats`), `sessions`, `learnersPerSession`, `connectRatePerSec`, `questionIntervalSec`, `answerWindowSec`,
`answerProbability`, `questionType` (SINGLE, MULTI, TEXT, WORD_CLOUD, MIX), `showResults`, `staggerPushes`,
`startAfterSec`, `codePrefix`, `sourceAddresses` (local IPs; each gives ~28k client ports to one target).
