#!/usr/bin/env python3
"""End-to-end load test for cb-ext-rts-service on a deployed environment (dev), through the public ingress.

Every simulated person does what the real page does (rts.auth.mode=pass, rts.auth.identity=demo):
  1. POST <base>/rts/v1/join with a demo token (unsigned JWT: sub, name, roles)  -> single-use join pass
  2. open  <base>/ws?pass=...                                                   -> SESSION_STATE (says which pod)
Per session (survey code): 1 PC (coordinator) joins first and claims the survey, then the participants.
When everyone is in, each PC pushes questions; participants answer after a random think time; the PC stops
answers after the answer window, and ends the survey at the end.

Reported: sockets opened/failed, which pod each socket landed on, push->participant latency, answer round trip,
answers recorded, server errors, sockets closed unexpectedly (with how long they lived: a constant lifetime
such as ~30 s points at a load balancer timeout), and each pod's own /stats.

Needs: Python 3.9+, `pip install websockets` (tested with websockets 12-16).

Examples:
  # 10 sessions x 50 participants
  python3 scripts/rts_dev_load_test.py --sessions 10 --participants 50

  # different size per session (4 sessions: 200, 150, 100, 20 participants)
  python3 scripts/rts_dev_load_test.py --participants 200,150,100,20

  # no arguments: asks for the number of sessions and participants
  python3 scripts/rts_dev_load_test.py
"""
import argparse
import asyncio
import base64
import json
import random
import resource
import ssl
import statistics
import sys
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from urllib.parse import urlencode, urlparse

try:
    import websockets
except ImportError:
    sys.exit("Install the WebSocket library first:  pip install websockets")

DEFAULT_BASE = "https://portal.dev.karmayogibharat.net/rts"
MAX_PARTICIPANTS = 200  # rts.room.max-participants


@dataclass
class Person:
    code: str
    user_id: str
    name: str
    pc: bool
    ws: object = None
    pod: str = "?"
    error: str = None
    opened_at: float = None
    closed_at: float = None
    close_code: int = None
    leaving: bool = False
    seq: int = 0
    sent: dict = field(default_factory=dict)          # requestId -> perf_counter()
    got_questions: dict = field(default_factory=dict)  # questionId -> perf_counter()
    answers_recorded: int = 0
    answers_not_recorded: Counter = field(default_factory=Counter)
    errors: Counter = field(default_factory=Counter)
    push_ids: dict = field(default_factory=dict)      # PC: questionId -> pushId


class Run:
    def __init__(self, args):
        self.args = args
        self.ssl = None
        if args.base.startswith("https"):
            self.ssl = ssl.create_default_context()
            if args.insecure:
                self.ssl.check_hostname = False
                self.ssl.verify_mode = ssl.CERT_NONE
        u = urlparse(args.base)
        self.ws_base = ("wss" if u.scheme == "https" else "ws") + "://" + u.netloc + u.path.rstrip("/")
        self.base = args.base.rstrip("/")
        self.role_claim = "realm_access.roles"
        self.pc_role = "PROGRAM_COORDINATOR"
        self.pushed_at = {}       # (code, questionId) -> perf_counter() when the PC sent it
        self.answer_rtt = []      # ms
        self.connect_ms = []      # ms, join call + WebSocket handshake
        self.join_errors = Counter()
        self.pod_stats = {}       # pod -> last /stats
        self.t0 = time.perf_counter()

    # ------------------------------------------------------------------ HTTP
    def _http(self, method, path, body=None, headers=None):
        data = json.dumps(body).encode() if body is not None else None
        h = {"Content-Type": "application/json", "Accept": "application/json"}
        h.update(headers or {})
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=self.args.timeout, context=self.ssl) as r:
                raw, status = r.read(), r.status
        except urllib.error.HTTPError as e:
            raw, status = e.read(), e.code
        try:
            return status, json.loads(raw or b"{}")
        except ValueError:
            snippet = raw[:80].decode("utf-8", "replace").replace("\n", " ")
            return status, {"error": {"code": "NOT_JSON", "message": snippet}}

    async def http(self, method, path, body=None, headers=None):
        return await asyncio.to_thread(self._http, method, path, body, headers)

    def demo_token(self, p):
        claims = {"sub": f"f:loadtest:{p.user_id}", "name": p.name}
        node = claims
        parts = self.role_claim.split(".")
        for k in parts[:-1]:
            node = node.setdefault(k, {})
        node[parts[-1]] = [self.pc_role] if p.pc else ["PUBLIC"]
        b64 = lambda o: base64.urlsafe_b64encode(json.dumps(o).encode()).decode().rstrip("=")
        return b64({"alg": "none", "typ": "JWT"}) + "." + b64(claims) + "."

    # ------------------------------------------------------------------ socket
    async def join_and_connect(self, p, sem):
        async with sem:
            t = time.perf_counter()
            try:
                # #14 validate (Tech Design 4.4): PCs LAUNCH, learners JOIN; the code is the rtsQuestionGroupId
                path = "/rts/v1/live-interaction/connect"
                status, env = await self.http("POST", path,
                                              {"request": {"programId": "load-program", "batchId": "load-batch",
                                                           "sessionId": "load-session", "rtsQuestionGroupId": p.code,
                                                           "action": "LAUNCH" if p.pc else "JOIN"}},
                                              {"x-authenticated-user-token": self.demo_token(p)})
                body = (env or {}).get("result") or {}
                if status != 200 or "pass" not in body:
                    params = (env or {}).get("params") or {}
                    code = params.get("err") or f"HTTP_{status}"
                    self.join_errors[code] += 1
                    p.error = f"join {status} {code}: {params.get('errmsg', '')}"
                    return
                if p.pc and body.get("role") != "COORDINATOR":
                    p.error = f"join gave role {body.get('role')}, not COORDINATOR (survey already claimed?)"
                    self.join_errors["PC_NOT_COORDINATOR"] += 1
                    return
                url = self.ws_base + "/ws" + "?" + urlencode({"pass": body["pass"]})
                p.ws = await websockets.connect(url, ssl=self.ssl if url.startswith("wss") else None,
                                                open_timeout=self.args.timeout, ping_interval=None,
                                                max_size=2 ** 20, max_queue=None)
                p.opened_at = time.perf_counter()
                self.connect_ms.append((p.opened_at - t) * 1000)
                asyncio.create_task(self.reader(p))
            except Exception as e:  # noqa: BLE001 - every failure kind is a result
                p.error = f"{type(e).__name__}: {e}"
                self.join_errors[type(e).__name__] += 1

    async def send(self, p, event, data=None):
        p.seq += 1
        rid = f"{p.user_id}-{p.seq}"
        p.sent[rid] = time.perf_counter()
        try:
            await p.ws.send(json.dumps({"event": event, "requestId": rid, "data": data or {}}))
        except Exception:  # noqa: BLE001 - socket gone; counted as an unexpected close
            pass

    async def reader(self, p):
        try:
            async for raw in p.ws:
                now = time.perf_counter()
                try:
                    f = json.loads(raw)
                except ValueError:
                    continue
                ev = f.get("type") or f.get("event")
                if ev == "SESSION_STATE":
                    p.pod = (f.get("data") or {}).get("pod") or p.pod
                elif ev == "CONNECTED":  # old protocol
                    p.pod = f.get("pod", "?")
                elif ev == "ERROR" or f.get("status") == "ERROR":
                    p.errors[(f.get("error") or {}).get("code", "?")] += 1
                elif ev == "SESSION_ENDED":
                    p.leaving = True
                elif ev == "PUSH_QUESTION_RESULT" and f.get("status") == "OK":
                    d = f.get("data") or {}
                    p.push_ids[d.get("questionId")] = d.get("pushId")
                    asyncio.create_task(self.stop_later(p, d.get("pushId")))
                elif ev == "QUESTION_PUSHED" and not p.pc:
                    q = f.get("data") or {}
                    qid = q.get("questionId")
                    if qid not in p.got_questions:
                        p.got_questions[qid] = now
                        asyncio.create_task(self.answer_later(p, q))
                elif ev == "SUBMIT_ANSWER_RESULT":
                    sent = p.sent.pop(f.get("requestId"), None)
                    if sent:
                        self.answer_rtt.append((now - sent) * 1000)
                    if f.get("status") == "RECORDED":
                        p.answers_recorded += 1
                    else:
                        p.answers_not_recorded[(f.get("error") or {}).get("code", "?")] += 1
        except Exception:  # noqa: BLE001
            pass
        finally:
            p.closed_at = time.perf_counter()
            rcvd = getattr(p.ws, "close_rcvd", None) or getattr(getattr(p.ws, "protocol", None), "close_rcvd", None)
            p.close_code = getattr(rcvd, "code", None) or getattr(p.ws, "close_code", None)

    async def answer_later(self, p, q):
        await asyncio.sleep(random.uniform(self.args.think_min, self.args.think_max))
        if p.leaving:
            return
        opts = q.get("options") or [{"id": "o1"}]
        await self.send(p, "SUBMIT_ANSWER", {"pushId": q.get("pushId"), "choice": [random.choice(opts)["id"]]})

    async def stop_later(self, pc, push_id):
        await asyncio.sleep(self.args.answer_window)
        if not pc.leaving:
            await self.send(pc, "STOP_ANSWERS", {"pushId": push_id})

    async def drive_pc(self, pc):
        if not pc.ws:
            return
        for n in range(1, self.args.questions + 1):
            qid = f"{pc.code}-Q{n}"
            self.pushed_at[(pc.code, qid)] = time.perf_counter()
            await self.send(pc, "PUSH_QUESTION", {"questionId": qid, "question": {
                "type": "SINGLE", "mode": "GRADED", "text": f"Load test question {n}",
                "options": [{"id": f"o{i + 1}", "text": t} for i, t in enumerate("ABCD")], "correctOptionIds": ["o1"]}})
            await asyncio.sleep(self.args.interval)

    # ------------------------------------------------------------------ pod /stats
    async def poll_stats(self, stop):
        """/stats answers from whichever pod the Service picks; polling often collects every pod."""
        while not stop.is_set():
            await self.collect_stats(4)
            try:
                await asyncio.wait_for(stop.wait(), self.args.stats_every)
            except asyncio.TimeoutError:
                pass

    async def collect_stats(self, tries):
        for _ in range(tries):
            try:
                status, s = await self.http("GET", "/stats")
                if status == 200 and s.get("pod"):
                    old = self.pod_stats.get(s["pod"], {})
                    s["_peakSeen"] = max(old.get("_peakSeen", 0), (s.get("connections") or {}).get("open", 0))
                    self.pod_stats[s["pod"]] = s
            except Exception:  # noqa: BLE001
                pass


def pct(values, p):
    if not values:
        return float("nan")
    v = sorted(values)
    return v[min(len(v) - 1, int(p * len(v)))]


def ms(values):
    return f"p50 {pct(values, .5):7.1f}  p95 {pct(values, .95):7.1f}  p99 {pct(values, .99):7.1f}  max {max(values or [float('nan')]):7.1f}"


def ask_plan(args):
    """--participants '50' or '200,150,20' (one per session); asks when not given."""
    if args.participants is None:
        if not sys.stdin.isatty():
            sys.exit("Give --sessions and --participants")
        args.sessions = args.sessions or int(input("Number of sessions: ").strip())
        ans = input(f"Participants per session (one number for all, or {args.sessions} numbers separated by commas): ")
        args.participants = ans.strip()
    sizes = [int(x) for x in str(args.participants).split(",") if x.strip()]
    if not sizes:
        sys.exit("No participant numbers")
    n = args.sessions or len(sizes)
    sizes = (sizes + [sizes[-1]] * n)[:n]
    for i, s in enumerate(sizes, 1):
        if s > MAX_PARTICIPANTS:
            print(f"WARNING: session {i} has {s} participants; the service allows {MAX_PARTICIPANTS} "
                  f"(rts.room.max-participants), the rest get PARTICIPANT_LIMIT_REACHED")
    return sizes


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", default=DEFAULT_BASE, help=f"RTS address through the ingress (default {DEFAULT_BASE})")
    ap.add_argument("--sessions", type=int, help="number of sessions (surveys)")
    ap.add_argument("--participants", help="participants per session: one number, or one per session (200,150,20)")
    ap.add_argument("--questions", type=int, default=5, help="questions each PC pushes (default 5)")
    ap.add_argument("--interval", type=float, default=15, help="seconds between questions (default 15)")
    ap.add_argument("--answer-window", type=float, default=10, help="seconds before the PC stops answers (default 10)")
    ap.add_argument("--think-min", type=float, default=1, help="participant think time, min seconds")
    ap.add_argument("--think-max", type=float, default=5, help="participant think time, max seconds")
    ap.add_argument("--ramp", type=float, default=30, help="spread participant joins over this many seconds")
    ap.add_argument("--concurrency", type=int, default=50, help="joins/handshakes in flight at once")
    ap.add_argument("--hold", type=float, default=0, help="extra seconds to keep sockets open after the questions")
    ap.add_argument("--prefix", default=time.strftime("LT%H%M%S"), help="survey code prefix (new codes every run)")
    ap.add_argument("--timeout", type=float, default=20, help="HTTP / handshake timeout seconds")
    ap.add_argument("--stats-every", type=float, default=5, help="seconds between /stats polls")
    ap.add_argument("--insecure", action="store_true", help="do not verify the TLS certificate")
    ap.add_argument("--json-out", help="write per-person results to this file")
    args = ap.parse_args()
    sizes = ask_plan(args)
    run = Run(args)

    total = len(sizes) + sum(sizes)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < total + 512:
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, total + 1024), hard))

    # 0. is RTS reachable, and in which mode?
    status, cfg = await run.http("GET", "/auth-config")
    if status != 200 or "mode" not in cfg:
        sys.exit(f"GET {run.base}/auth-config -> HTTP {status} {cfg}\n"
                 "RTS is not reachable here: is the /rts ingress deployed? (curl -sI <base> should give 301)")
    if cfg.get("mode") != "pass" or cfg.get("identity") != "demo":
        sys.exit(f"auth-config is {cfg}; this script needs rts.auth.mode=pass and rts.auth.identity=demo (dev demo)")
    run.role_claim = cfg.get("roleClaim") or run.role_claim
    run.pc_role = cfg.get("coordinatorRole") or run.pc_role

    sessions = []
    for i, n in enumerate(sizes, 1):
        code = f"{args.prefix}-S{i:02d}"
        pc = Person(code, f"{code}-pc", f"PC {i}", True)
        sessions.append((code, pc, [Person(code, f"{code}-u{j:03d}", f"User {i}.{j}", False) for j in range(1, n + 1)]))
    print(f"target {run.base}   prefix {args.prefix}")
    print(f"sessions {len(sizes)}  participants {sizes}  sockets {total}  questions {args.questions} "
          f"every {args.interval}s  ramp {args.ramp}s (~{sum(sizes) / max(args.ramp, 1):.0f} joins/s)\n")

    stop = asyncio.Event()
    poller = asyncio.create_task(run.poll_stats(stop))
    sem = asyncio.Semaphore(args.concurrency)

    # 1. PCs first: the first coordinator join claims the survey
    await asyncio.gather(*(run.join_and_connect(pc, sem) for _, pc, _ in sessions))
    print(f"[{time.perf_counter() - run.t0:6.1f}s] PCs connected {sum(1 for _, pc, _ in sessions if pc.ws)}/{len(sessions)}")

    # 2. participants, spread over --ramp seconds
    learners = [p for _, _, ps in sessions for p in ps]
    random.shuffle(learners)
    gap = args.ramp / max(1, len(learners))

    async def staggered(k, p):
        await asyncio.sleep(k * gap)
        await run.join_and_connect(p, sem)

    await asyncio.gather(*(staggered(k, p) for k, p in enumerate(learners)))
    up = sum(1 for p in learners if p.ws)
    print(f"[{time.perf_counter() - run.t0:6.1f}s] participants connected {up}/{len(learners)}")
    await asyncio.sleep(2)

    # 3. questions
    print(f"[{time.perf_counter() - run.t0:6.1f}s] pushing questions ...")
    # the rooms wait in the lobby until Start
    await asyncio.gather(*(run.send(pc, "START_SESSION") for _, pc, _ in sessions if pc.ws))
    await asyncio.gather(*(run.drive_pc(pc) for _, pc, _ in sessions))
    await asyncio.sleep(args.answer_window + args.think_max + 2)
    if args.hold:
        print(f"holding sockets {args.hold}s ...")
        await asyncio.sleep(args.hold)
    await run.collect_stats(10)

    # 4. end
    everyone = [pc for _, pc, _ in sessions] + learners
    for p in everyone:
        p.leaving = True
    await asyncio.gather(*(run.send(pc, "END_SESSION") for _, pc, _ in sessions if pc.ws))
    await asyncio.sleep(2)
    await asyncio.gather(*(p.ws.close() for p in everyone if p.ws), return_exceptions=True)
    stop.set()
    await poller

    # ------------------------------------------------------------------ report
    elapsed = time.perf_counter() - run.t0
    print(f"\n=== PER SESSION ===   (run took {elapsed:.0f}s)")
    print(f"{'session':<16}{'pcPod':<34}{'joined':>9}{'questions got':>16}{'answers ok':>13}{'push p95 ms':>13}")
    all_push = []
    for code, pc, ps in sessions:
        qids = [q for (c, q) in run.pushed_at if c == code]
        ok = [p for p in ps if p.ws]
        got = sum(1 for p in ok for q in qids if q in p.got_questions)
        lat = [(p.got_questions[q] - run.pushed_at[(code, q)]) * 1000 for p in ok for q in qids if q in p.got_questions]
        all_push += lat
        rec = sum(p.answers_recorded for p in ok)
        pod = pc.pod if pc.ws else f"FAILED: {pc.error}"
        print(f"{code:<16}{pod[:32]:<34}{f'{len(ok)}/{len(ps)}':>9}{f'{got}/{len(ok) * len(qids)}':>16}"
              f"{f'{rec}/{len(ok) * len(qids)}':>13}{pct(lat, .95):>13.1f}")

    print("\n=== SOCKETS PER POD (where the load balancer put them) ===")
    per_pod = Counter(p.pod for p in everyone if p.ws)
    for pod, n in per_pod.most_common():
        print(f"  {pod:<45} {n}")

    print("\n=== CROSS-POD DELIVERY (participants on a different pod than their PC, via Redis) ===")
    x_exp = x_got = 0
    x_lat = []
    for code, pc, ps in sessions:
        if not pc.ws or pc.pod == "?":
            continue
        qids = [q for (c, q) in run.pushed_at if c == code]
        other = [p for p in ps if p.ws and p.pod not in ("?", pc.pod)]
        got = sum(1 for p in other for q in qids if q in p.got_questions)
        x_lat += [(p.got_questions[q] - run.pushed_at[(code, q)]) * 1000
                  for p in other for q in qids if q in p.got_questions]
        x_exp += len(other) * len(qids)
        x_got += got
        print(f"  {code:<16} PC on {pc.pod[-5:]}  {len(other):>3} participants on other pods  got {got}/{len(other) * len(qids)}")
    if x_exp:
        verdict = "WORKING" if x_got == x_exp else ("NOT working" if x_got == 0 else "PARTIAL")
        print(f"  => cross-pod {verdict}: {x_got}/{x_exp} delivered, p95 {pct(x_lat, .95):.1f} ms")
    else:
        print("  no participant landed on another pod than its PC (one pod only?)")

    print("\n=== LATENCY (ms) ===")
    print(f"  join + connect      {ms(run.connect_ms)}")
    print(f"  question -> learner {ms(all_push)}")
    print(f"  answer round trip   {ms(run.answer_rtt)}")

    print("\n=== PROBLEMS ===")
    if run.join_errors:
        print(f"  join/connect failures: {dict(run.join_errors)}")
        for p in [p for p in everyone if p.error][:5]:
            print(f"    e.g. {p.user_id}: {p.error[:150]}")
    errs = sum((p.errors for p in everyone), Counter())
    if errs:
        print(f"  server ERROR frames: {dict(errs)}")
    nrec = sum((p.answers_not_recorded for p in everyone), Counter())
    if nrec:
        print(f"  answers NOT_RECORDED: {dict(nrec)}")
    unexpected = [p for p in everyone if p.ws and p.closed_at and p.closed_at - run.t0 < elapsed - 5]
    if unexpected:
        lives = [p.closed_at - p.opened_at for p in unexpected]
        print(f"  sockets closed before the end: {len(unexpected)}  close codes {dict(Counter(p.close_code for p in unexpected))}")
        print(f"    lifetime s: min {min(lives):.0f}  median {statistics.median(lives):.0f}  max {max(lives):.0f}"
              "   (all about the same, e.g. ~30 s => a load balancer / proxy timeout, not the service)")
    if not (run.join_errors or errs or nrec or unexpected):
        print("  none")

    print("\n=== PODS (their own GET /stats) ===")
    if not run.pod_stats:
        print("  /stats not reachable")
    for pod, s in sorted(run.pod_stats.items()):
        c, mem = s.get("connections") or {}, s.get("memoryMb") or {}
        print(f"  {pod:<40} peak sockets {c.get('peak')}  cpus {s.get('cpusVisibleToJvm')}  "
              f"heap {mem.get('heapUsed')}/{mem.get('heapMax')} MB  slow dropped "
              f"{(s.get('totals') or {}).get('slowClientsDropped')}")
    if len(run.pod_stats) < len(per_pod):
        print(f"  (saw /stats from {len(run.pod_stats)} of {len(per_pod)} pods; the Service picks the pod per call)")

    expected = sum(len([p for p in ps if p.ws]) * args.questions for _, _, ps in sessions)
    delivered = sum(len(p.got_questions) for p in learners)
    print("\n=== VERDICT ===")
    print(f"  sockets open {sum(1 for p in everyone if p.ws)}/{total}   questions delivered {delivered}/{expected}   "
          f"answers recorded {sum(p.answers_recorded for p in learners)}")
    good = not run.join_errors and delivered == expected and not unexpected and pct(all_push, .95) < 1000
    print("  PASS: this load is fine" if good else "  CHECK the problems above before adding more load")

    if args.json_out:
        with open(args.json_out, "w") as f:
            json.dump([{"user": p.user_id, "code": p.code, "pc": p.pc, "pod": p.pod, "error": p.error,
                        "questions": len(p.got_questions), "recorded": p.answers_recorded,
                        "closeCode": p.close_code,
                        "lifetimeS": round(p.closed_at - p.opened_at, 1) if p.closed_at and p.opened_at else None}
                       for p in everyone], f, indent=1)
        print(f"  per-person results -> {args.json_out}")
    return 0 if good else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
