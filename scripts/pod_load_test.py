#!/usr/bin/env python3
"""Multi-session, multi-pod load test for cb-ext-rts-service.

Opens N sessions (rooms), each with 1 trainer + M learners, sends QUESTION
events from every trainer, and reports per session AND per pod which learners
received them. This tells you whether a trainer on pod A reaches learners that
landed on pod B.

How learners are spread over pods:
  * one --url (ingress / Service)  -> the load balancer decides; use
    --k8s-selector so the script reads `kubectl logs` to learn which pod each
    client landed on.
  * several --url (e.g. one kubectl port-forward per pod) -> learners are
    placed round-robin over the URLs, trainer on --trainer-url (default first).

Examples:
  # through the dev ingress, pod placement read from kubectl logs
  python scripts/pod_load_test.py \
      --url wss://<dev-host>/<rts-path>/ws \
      --k8s-selector app=cb-ext-rts-service --namespace <ns>

  # deterministic: port-forward each pod and pin learners to them
  python scripts/pod_load_test.py --url ws://127.0.0.1:8081/ws --url ws://127.0.0.1:8082/ws
"""
import argparse
import asyncio
import json
import re
import resource
import ssl
import statistics
import subprocess
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, field
from urllib.parse import urlencode

import websockets


@dataclass
class Client:
    client_id: str
    role: str
    room: str
    url: str
    source_ip: str = None
    pod: str = "?"
    ws: object = None
    error: str = None
    received: dict = field(default_factory=dict)  # eventId -> perf_counter()


def raise_fd_limit(needed):
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < needed:
        new_soft = min(hard, max(needed, 4096))
        resource.setrlimit(resource.RLIMIT_NOFILE, (new_soft, hard))
        print(f"fd limit raised {soft} -> {new_soft}")
        if new_soft < needed:
            print(f"WARNING: hard fd limit {hard} < {needed}; run `ulimit -n {needed}` first")


def full_url(base, client):
    sep = "&" if "?" in base else "?"
    return base + sep + urlencode({"room": client.room, "clientId": client.client_id, "role": client.role})


async def reader(client):
    try:
        async for raw in client.ws:
            now = time.perf_counter()
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            # Optional server hello: {"type":"CONNECTED","pod":"..."}
            if msg.get("type") in ("CONNECTED", "WELCOME") and msg.get("pod"):
                client.pod = msg["pod"]
                continue
            event_id = msg.get("eventId")
            if event_id and event_id not in client.received:
                client.received[event_id] = now
    except websockets.ConnectionClosed:
        pass


async def connect(client, args, sem, ssl_ctx, headers):
    async with sem:
        try:
            client.ws = await websockets.connect(
                full_url(client.url, client),
                open_timeout=args.open_timeout,
                ssl=ssl_ctx if client.url.startswith("wss") else None,
                extra_headers=headers,
                max_queue=None,
                **({"local_addr": (client.source_ip, 0)} if client.source_ip else {}),
            )
            asyncio.create_task(reader(client))
        except Exception as e:  # noqa: BLE001 - report every failure kind
            client.error = f"{type(e).__name__}: {e}"
        if args.ramp_delay:
            await asyncio.sleep(args.ramp_delay)


def pods_from_kubectl(args, run_id):
    cmd = ["kubectl", "logs", "-l", args.k8s_selector, "--prefix", "--tail=-1",
           f"--since={args.k8s_since}", "--max-log-requests=50"]
    if args.namespace:
        cmd += ["-n", args.namespace]
    if args.context:
        cmd += ["--context", args.context]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.TimeoutExpired) as e:
        print(f"kubectl failed: {e}")
        return {}
    if out.returncode != 0:
        print(f"kubectl failed: {out.stderr.strip()}")
        return {}
    pattern = re.compile(r"^\[pod/([^/\]]+)[^\]]*\].*?CONNECT pod=(\S+) client=(" + re.escape(run_id) + r"\S*)")
    mapping = {}
    for line in out.stdout.splitlines():
        m = pattern.search(line)
        if m:
            mapping[m.group(3)] = m.group(1)  # k8s pod name; POD_NAME env may be unset
    return mapping


def pct(values, p):
    if not values:
        return float("nan")
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(p * len(ordered)))]


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", action="append", required=True,
                    help="WebSocket base URL ending in /ws; repeat to pin learners round-robin to several pods")
    ap.add_argument("--source-ip", action="append", default=[],
                    help="local IP to connect from; repeat to spread learners round-robin over several IPs")
    ap.add_argument("--trainer-url", type=int, default=0, help="index of --url the trainers use")
    ap.add_argument("--sessions", type=int, default=5)
    ap.add_argument("--learners", type=int, default=200, help="learners per session")
    ap.add_argument("--messages", type=int, default=5, help="QUESTION events per trainer")
    ap.add_argument("--interval", type=float, default=2.0, help="seconds between events")
    ap.add_argument("--settle", type=float, default=5.0, help="seconds to wait for deliveries after last event")
    ap.add_argument("--concurrency", type=int, default=50, help="parallel handshakes")
    ap.add_argument("--ramp-delay", type=float, default=0.0, help="sleep after each handshake (per slot)")
    ap.add_argument("--open-timeout", type=float, default=20)
    ap.add_argument("--header", action="append", default=[], help="extra handshake header 'Name: value'")
    ap.add_argument("--insecure", action="store_true", help="skip TLS verification for wss")
    ap.add_argument("--run-id", default=time.strftime("RT%H%M%S"), help="prefix for room/client ids")
    ap.add_argument("--hold", type=float, default=0, help="keep sockets open N seconds before closing")
    ap.add_argument("--k8s-selector", help="label selector to read pod placement from kubectl logs")
    ap.add_argument("--namespace")
    ap.add_argument("--context")
    ap.add_argument("--k8s-since", default="30m")
    ap.add_argument("--json-out", help="write raw per-client results here")
    args = ap.parse_args()

    total = args.sessions * (args.learners + 1)
    raise_fd_limit(total + 256)

    ssl_ctx = None
    if args.insecure:
        ssl_ctx = ssl.create_default_context()
        ssl_ctx.check_hostname = False
        ssl_ctx.verify_mode = ssl.CERT_NONE
    elif any(u.startswith("wss") for u in args.url):
        ssl_ctx = ssl.create_default_context()
    headers = [tuple(h.split(":", 1)) for h in args.header]
    headers = [(k.strip(), v.strip()) for k, v in headers]

    trainers, learners = [], []
    for s in range(1, args.sessions + 1):
        room = f"{args.run_id}-S{s}"
        trainers.append(Client(f"{room}-T", "trainer", room, args.url[args.trainer_url],
                               args.source_ip[0] if args.source_ip else None))
        for i in range(1, args.learners + 1):
            url = args.url[(i - 1) % len(args.url)]
            ip = args.source_ip[(i - 1) % len(args.source_ip)] if args.source_ip else None
            learners.append(Client(f"{room}-L{i:03d}", "learner", room, url, ip))

    print(f"run-id={args.run_id}  sessions={args.sessions}  learners/session={args.learners}  "
          f"sockets={total}  urls={len(args.url)}")
    sem = asyncio.Semaphore(args.concurrency)
    t0 = time.perf_counter()
    # Learners first so the room is populated before the trainer publishes.
    await asyncio.gather(*(connect(c, args, sem, ssl_ctx, headers) for c in learners))
    await asyncio.gather(*(connect(c, args, sem, ssl_ctx, headers) for c in trainers))
    connected = [c for c in trainers + learners if c.ws]
    failed = [c for c in trainers + learners if c.error]
    print(f"connected {len(connected)}/{total} in {time.perf_counter() - t0:.1f}s, failed {len(failed)}")
    for c in failed[:10]:
        print(f"  FAIL {c.client_id}: {c.error}")
    await asyncio.sleep(1.0)

    # Pod placement: server hello > kubectl logs > URL used.
    if args.k8s_selector:
        mapping = pods_from_kubectl(args, args.run_id)
        print(f"kubectl logs: found pod for {len(mapping)}/{len(connected)} clients")
        for c in trainers + learners:
            if c.pod == "?" and c.client_id in mapping:
                c.pod = mapping[c.client_id]
    if len(args.url) > 1:
        for c in trainers + learners:
            if c.pod == "?":
                c.pod = f"url[{args.url.index(c.url)}]"

    sent_at = {}  # (room, eventId) -> perf_counter()

    async def drive(trainer):
        if not trainer.ws:
            return
        for n in range(1, args.messages + 1):
            event_id = f"{trainer.room}-Q{n}"
            sent_at[(trainer.room, event_id)] = time.perf_counter()
            await trainer.ws.send(json.dumps({"type": "QUESTION", "eventId": event_id,
                                              "payload": f"question {n}"}))
            await asyncio.sleep(args.interval)

    await asyncio.gather(*(drive(t) for t in trainers))
    await asyncio.sleep(args.settle)

    # ---- report ----
    print("\n=== PER SESSION ===")
    print(f"{'session':<16}{'trainerPod':<40}{'learners':>9}{'delivered':>12}{'rate':>8}{'p50ms':>9}{'p95ms':>9}")
    by_room = defaultdict(list)
    for c in learners:
        by_room[c.room].append(c)
    grand_exp = grand_got = 0
    cross_pod_exp = cross_pod_got = 0
    per_pod = defaultdict(lambda: [0, 0, 0])  # pod -> [learners, expected, delivered]
    session_pod_rows = []
    for t in trainers:
        events = [e for (r, e) in sent_at if r == t.room]
        ok = [c for c in by_room[t.room] if c.ws]
        lat, got = [], 0
        pod_split = defaultdict(lambda: [0, 0, 0])
        for c in ok:
            for e in events:
                if e in c.received:
                    got += 1
                    lat.append((c.received[e] - sent_at[(t.room, e)]) * 1000)
            hits = sum(e in c.received for e in events)
            for bucket in (pod_split[c.pod], per_pod[c.pod]):
                bucket[0] += 1
                bucket[1] += len(events)
                bucket[2] += hits
            if c.pod != "?" and t.pod != "?" and c.pod != t.pod:
                cross_pod_exp += len(events)
                cross_pod_got += hits
        exp = len(ok) * len(events)
        grand_exp += exp
        grand_got += got
        rate = f"{100 * got / exp:.1f}%" if exp else "-"
        print(f"{t.room:<16}{t.pod[:38]:<40}{len(ok):>9}{f'{got}/{exp}':>12}{rate:>8}"
              f"{pct(lat, .5):>9.1f}{pct(lat, .95):>9.1f}")
        for pod, (n, e, g) in sorted(pod_split.items()):
            tag = "same pod" if pod == t.pod else ("unknown" if "?" in (pod, t.pod) else "OTHER pod")
            session_pod_rows.append(f"  {t.room:<14} learnersOn={pod[:38]:<40} n={n:<4} got {g}/{e}  [{tag}]")

    print("\n=== PER SESSION x LEARNER POD ===")
    print("\n".join(session_pod_rows))
    print("\n=== PER POD (all sessions) ===")
    for pod, (n, e, g) in sorted(per_pod.items()):
        print(f"  {pod:<45} learners={n:<5} got {g}/{e}")

    print("\n=== VERDICT ===")
    print(f"overall delivery {grand_got}/{grand_exp}")
    if cross_pod_exp:
        print(f"learners on a DIFFERENT pod than their trainer: got {cross_pod_got}/{cross_pod_exp}")
        if cross_pod_got == 0:
            print("=> cross-pod fan-out NOT working (check every pod uses the same Redis).")
        elif cross_pod_got == cross_pod_exp:
            print("=> cross-pod fan-out working.")
        else:
            print("=> cross-pod fan-out PARTIAL - check logs / broker.")
    elif all(c.pod == "?" for c in learners):
        print("pod placement unknown: pass --k8s-selector, several --url, or add a CONNECTED hello on the server.")
    else:
        print("every learner landed on its trainer's pod - no cross-pod case exercised; rerun or use several --url.")

    if args.json_out:
        with open(args.json_out, "w") as f:
            json.dump([{"client": c.client_id, "role": c.role, "room": c.room, "pod": c.pod, "sourceIp": c.source_ip,
                        "error": c.error, "received": sorted(c.received)} for c in trainers + learners], f, indent=1)
        print(f"raw results -> {args.json_out}")

    if args.hold:
        print(f"holding sockets {args.hold}s ...")
        await asyncio.sleep(args.hold)
    await asyncio.gather(*(c.ws.close() for c in connected), return_exceptions=True)
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
