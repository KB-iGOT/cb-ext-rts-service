#!/usr/bin/env python3
"""Find how many WebSocket sockets ONE cb-ext-rts-service pod can serve.

Drives the load generator in loadgen/ (one or more instances) in steps: every step adds surveys
(1 PC + N learners each), waits until the sockets are open, holds so latency settles, then records one CSV row
with client numbers (load generator) and pod numbers (the pod's GET /stats). Stops at the first step that breaks
a limit.

The pod's /stats is read through the load generator (GET /loadtest/target-stats) unless --server is given, so
only the load generator needs to be reachable from where this script runs.

Only the Python standard library is needed.

Local:
  python3 scripts/capacity_ramp.py --loadgen http://localhost:7017 --ws-url ws://localhost:8080/ws \
      --start 20 --step 20 --max 140 --cpu-limit 1

Kubernetes (load generator pod in the cluster, kubectl port-forward pod/cb-ext-rts-loadgen 7017:7017):
  python3 scripts/capacity_ramp.py --loadgen http://localhost:7017 \
      --ws-url ws://cb-ext-rts-service.<namespace>.svc.cluster.local:8080/ws --cpu-limit 1
"""
import argparse
import csv
import json
import sys
import time
import urllib.request

COLUMNS = ["step", "surveys", "socketsExpected", "socketsOpen", "connectFailed", "closedUnexpectedly",
           "pushP95ms", "pushP99ms", "answerP95ms", "connectP95ms", "questionsReceived", "answersRecorded",
           "answersNotRecorded", "podSessionsLive", "podLargestSession", "podConnections", "podCpuCores", "podFramesOutPerSec", "podFanoutP99ms",
           "podHeapUsedMb", "podHeapMaxMb", "podDirectMb", "podKbPerConn", "podGcMsPerSec", "podSlowDropped",
           "podIdleClosed", "verdict"]


def call(method, url, body=None, timeout=30):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read() or b"{}")


def split(total, parts):
    base, extra = divmod(total, parts)
    return [base + (1 if i < extra else 0) for i in range(parts)]


def loadgen_totals(loadgens):
    """Sum counters over load generators; worst (max) latency percentile across them."""
    t = {"open": 0, "expected": 0, "queued": 0, "failed": 0, "closedUnexpectedly": 0, "received": 0,
         "recorded": 0, "notRecorded": 0, "push95": 0, "push99": 0, "ans95": 0, "conn95": 0}
    for lg in loadgens:
        s = call("GET", lg + "/loadtest/status")
        c = s["connections"]
        for k in ("open", "expected", "queued", "failed", "closedUnexpectedly"):
            t[k] += c.get(k, 0)
        t["received"] += s["questions"]["receivedByLearners"]
        t["recorded"] += s["answers"]["recorded"]
        t["notRecorded"] += sum(s["answers"]["notRecorded"].values())
        lat = s["latencyMs"]
        t["push95"] = max(t["push95"], lat["pushToLearner"].get("p95") or 0)
        t["push99"] = max(t["push99"], lat["pushToLearner"].get("p99") or 0)
        t["ans95"] = max(t["ans95"], lat["answerRoundTrip"].get("p95") or 0)
        t["conn95"] = max(t["conn95"], lat["connect"].get("p95") or 0)
    return t


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--server", help="pod under test, HTTP base URL as seen from HERE (optional: by default "
                    "its /stats is read through the first load generator)")
    ap.add_argument("--target-http", help="pod under test, HTTP base URL as seen from the LOAD GENERATOR "
                    "(default: --ws-url with ws->http and /ws removed)")
    ap.add_argument("--loadgen", action="append", required=True, help="load generator base URL (repeatable)")
    ap.add_argument("--ws-url", required=True, help="WebSocket URL of the pod AS SEEN FROM the load generator")
    ap.add_argument("--learners", type=int, default=199, help="learners per survey (+1 PC = 200 sockets)")
    ap.add_argument("--start", type=int, default=50, help="surveys in the first step")
    ap.add_argument("--step", type=int, default=50, help="surveys added per step")
    ap.add_argument("--max", type=int, default=2000, help="stop after this many surveys")
    ap.add_argument("--hold", type=int, default=90, help="seconds to hold each step before measuring (>= 60)")
    ap.add_argument("--open-timeout", type=int, default=300, help="max seconds to wait for a step's sockets")
    ap.add_argument("--interval", type=int, default=30, help="seconds between questions per survey")
    ap.add_argument("--answer-window", type=int, default=10)
    ap.add_argument("--connect-rate", type=int, default=500, help="new sockets per second per load generator")
    ap.add_argument("--question-type", default="MIX")
    ap.add_argument("--cpu-limit", type=float, default=None, help="pod CPU limit in cores (for the CPU check)")
    ap.add_argument("--max-push-p95", type=float, default=500, help="limit: push->learner p95 ms")
    ap.add_argument("--max-cpu-pct", type=float, default=80, help="limit: %% of --cpu-limit")
    ap.add_argument("--max-heap-pct", type=float, default=85, help="limit: heap used %% of max")
    ap.add_argument("--max-fail-pct", type=float, default=0.5, help="limit: connect failures %% of expected")
    ap.add_argument("--csv", default="capacity.csv")
    ap.add_argument("--code-prefix", default="CAP")
    ap.add_argument("--source-ip", action="append", default=[],
                    help="local source IP for client sockets, repeatable (each gives ~28k ports to one target; "
                         "e.g. 127.0.0.1, 127.0.0.2 locally; set before the run grows)")
    a = ap.parse_args()

    loadgens = [u.rstrip("/") for u in a.loadgen]
    target_http = (a.target_http or a.ws_url.replace("wss://", "https://").replace("ws://", "http://")
                   .rsplit("/ws", 1)[0]).rstrip("/")
    stats_url = a.server.rstrip("/") + "/stats" if a.server else loadgens[0] + "/loadtest/target-stats"

    # start every load generator with its share of the first step
    for i, (lg, n) in enumerate(zip(loadgens, split(a.start, len(loadgens)))):
        call("POST", lg + "/loadtest/start", {
            "targetWsUrl": a.ws_url, "targetHttpUrl": target_http, "authMode": "dev",
            "sessions": n, "learnersPerSession": a.learners, "connectRatePerSec": a.connect_rate,
            "questionIntervalSec": a.interval, "answerWindowSec": a.answer_window, "answerProbability": 0.95,
            "questionType": a.question_type, "showResults": True, "staggerPushes": True, "startAfterSec": 5,
            "codePrefix": f"{a.code_prefix}{i}-", "sourceAddresses": a.source_ip})

    print(f"pod: {call('GET', stats_url)['pod']}   load generators: {len(loadgens)}   target: {a.ws_url}")

    out = open(a.csv, "w", newline="")
    w = csv.DictWriter(out, fieldnames=COLUMNS)
    w.writeheader()
    surveys, step, last_ok = a.start, 1, None
    try:
        while True:
            # wait for the sockets of this step
            t0 = time.time()
            while time.time() - t0 < a.open_timeout:
                t = loadgen_totals(loadgens)
                if t["queued"] == 0 and t["open"] + t["failed"] >= t["expected"]:
                    break
                time.sleep(5)
            time.sleep(a.hold)
            t = loadgen_totals(loadgens)
            p = call("GET", stats_url)
            r, m, conns = p["ratesPerSec"], p["memoryMb"], p["connections"]
            cpu = r.get("cpuCoresUsed") or 0
            reasons = []
            if t["expected"] and t["failed"] * 100.0 / t["expected"] > a.max_fail_pct:
                reasons.append("connect failures")
            if t["closedUnexpectedly"] > 0:
                reasons.append("sockets dropped")
            if t["push95"] > a.max_push_p95:
                reasons.append("push p95")
            if a.cpu_limit and cpu * 100.0 / a.cpu_limit > a.max_cpu_pct:
                reasons.append("cpu")
            if m["heapMax"] and m["heapUsed"] * 100.0 / m["heapMax"] > a.max_heap_pct:
                reasons.append("heap")
            if p["totals"]["slowClientsDropped"] > 0:
                reasons.append("slow clients dropped")
            verdict = "OK" if not reasons else "LIMIT: " + ", ".join(reasons)
            row = {
                "step": step, "surveys": surveys, "socketsExpected": t["expected"], "socketsOpen": t["open"],
                "connectFailed": t["failed"], "closedUnexpectedly": t["closedUnexpectedly"],
                "pushP95ms": t["push95"], "pushP99ms": t["push99"], "answerP95ms": t["ans95"],
                "connectP95ms": t["conn95"], "questionsReceived": t["received"], "answersRecorded": t["recorded"],
                "answersNotRecorded": t["notRecorded"], "podSessionsLive": p["sessions"]["live"],
                "podLargestSession": p["sessions"]["largestSockets"], "podConnections": conns["open"], "podCpuCores": cpu,
                "podFramesOutPerSec": r.get("framesOut"), "podFanoutP99ms": p["fanoutMs"].get("p99"),
                "podHeapUsedMb": m["heapUsed"], "podHeapMaxMb": m["heapMax"], "podDirectMb": m["direct"],
                "podKbPerConn": m["kbPerConnection"], "podGcMsPerSec": r.get("gcMsPerSec"),
                "podSlowDropped": p["totals"]["slowClientsDropped"], "podIdleClosed": p["totals"]["idleClosed"],
                "verdict": verdict}
            w.writerow(row)
            out.flush()
            print(f"step {step:>2}: {surveys:>5} surveys ({p['sessions']['live']} live on pod) "
                  f"{t['open']:>7}/{t['expected']:<7} sockets  "
                  f"push p95 {t['push95']:>6} ms  cpu {cpu:>5} cores  heap {m['heapUsed']}/{m['heapMax']} MB  "
                  f"{verdict}")
            if reasons:
                break
            last_ok = (surveys, t["open"])
            if surveys >= a.max:
                break
            surveys = min(a.max, surveys + a.step)
            step += 1
            for lg, n in zip(loadgens, split(surveys, len(loadgens))):
                call("PUT", f"{lg}/loadtest/sessions/{n}")
    except KeyboardInterrupt:
        print("interrupted")
    finally:
        for lg in loadgens:
            try:
                call("POST", lg + "/loadtest/stop")
            except Exception as e:  # keep stopping the others
                print(f"stop failed on {lg}: {e}", file=sys.stderr)
        out.close()
    if last_ok:
        print(f"\nLast step within limits: {last_ok[0]} live sessions = {last_ok[1]} sockets on one pod. CSV: {a.csv}")
    else:
        print(f"\nThe first step already broke a limit. CSV: {a.csv}")


if __name__ == "__main__":
    main()
