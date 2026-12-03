#!/usr/bin/env python3
"""Join a Real Time Survey from a terminal.

  pip install websockets
  python3 rts_terminal.py --server ws://192.168.0.7:8080 --code FRIENDS1 --name "Ravi Kumar"
  python3 rts_terminal.py --server ws://192.168.0.7:8080 --code FRIENDS1 --name Meena --pc

Learner: when a question appears, type the option number (or "1,3" for multiple choice, or your words/text)
and press Enter.
PC: type  push <question>? opt1 | opt2 | opt3     (single choice, e.g.  push Best day? Mon | Tue | Wed)
          stop | resume | show | reveal | end | quit
Use wss://<dev-domain>/rts for the dev environment.

By default the server hands out join passes: this script gets one from POST /rts/v1/join first, sending only the
survey code. Who you are, your name and your role come from the token: --token (a Keycloak access token; --name and
--pc are then ignored) or, when the server runs with rts.auth.identity=demo, an unsigned demo token built from
--name and --pc.
"""
import argparse
import base64
import asyncio
import json
import random
import sys
import urllib.error
import urllib.request
from urllib.parse import urlencode

import websockets


def say(text):
    print(text, flush=True)


def demo_token(user_id, name, pc, auth):
    """Demo only: an unsigned token with the claims an iGOT token has (sub, name, roles at the configured claim)."""
    def b64(o):
        return base64.urlsafe_b64encode(json.dumps(o).encode()).decode().rstrip("=")
    claims = {"sub": user_id, "name": name}
    path = (auth.get("roleClaim") or "realm_access.roles").split(".")
    node = claims
    for k in path[:-1]:
        node = node.setdefault(k, {})
    node[path[-1]] = [auth["coordinatorRole"]] if pc and auth.get("coordinatorRole") else []
    return b64({"alg": "none", "typ": "JWT"}) + "." + b64(claims) + "."


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True, help="e.g. ws://192.168.0.7:8080 or wss://<dev-domain>/rts")
    ap.add_argument("--code", required=True, help="survey code, same for everyone")
    ap.add_argument("--name", help="your name (demo token or dev mode; a real token carries it)")
    ap.add_argument("--pc", action="store_true", help="join as the coordinator (starts the survey)")
    ap.add_argument("--token", help="Keycloak access token (servers with rts.auth.identity=jwt)")
    a = ap.parse_args()
    if not a.token and not a.name:
        sys.exit("--name is required without --token")
    role = "COORDINATOR" if a.pc else "PARTICIPANT"
    user_id = (a.name or "").lower().replace(" ", "-")[:20] + "-" + format(random.randrange(16**4), "04x")
    server = a.server.rstrip("/")
    http = "http" + server[2:] if server.startswith("ws") else server   # ws:// -> http://, wss:// -> https://

    def get_json(path, body=None, token=None):
        req = urllib.request.Request(http + path, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json",
                                              **({"Authorization": "Bearer " + token} if token else {})})
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            err = json.loads(e.read() or b"{}").get("error") or {}
            sys.exit(f"{path}: {e.code} {err.get('code')} {err.get('message') or ''}")

    auth = get_json("/auth-config")
    if auth.get("mode") == "dev":
        query = {"rtsCode": a.code, "userId": user_id, "role": role, "name": a.name}
    else:
        token = a.token or (demo_token(user_id, a.name, a.pc, auth) if auth.get("identity") == "demo" else None)
        if not token:
            sys.exit("This server checks Keycloak tokens: pass --token <access token>")
        p = get_json("/rts/v1/join", {"rtsCode": a.code}, token)
        query = {"pass": p["pass"]}
        a.name, a.pc = p["name"], p["role"] == "COORDINATOR"   # as the server read the token
    url = server + "/ws?" + urlencode(query)
    state = {"push": None, "seq": 0}

    async with websockets.connect(url) as ws:
        say(f"Connected to {a.server} as {a.name} ({'PC' if a.pc else 'learner'}) in survey {a.code}")

        async def send(event, data=None):
            state["seq"] += 1
            await ws.send(json.dumps({"event": event, "requestId": f"t{state['seq']}", "data": data or {}}))

        async def reader():
            async for raw in ws:
                f = json.loads(raw)
                e, d = f.get("event"), f.get("data") or {}
                if f.get("status") == "ERROR" or e == "ERROR":
                    say(f"  ! {(f.get('error') or {}).get('code')}: {(f.get('error') or {}).get('message')}")
                elif e == "SESSION_STATE":
                    say(f"  status: {d.get('status')}  (pod {d.get('pod')}, {d.get('connected')} learner(s) connected)")
                    if a.pc and d.get("participants"):
                        here = [p["name"] for p in d["participants"] if p.get("connected")]
                        gone = [p["name"] for p in d["participants"] if not p.get("connected")]
                        say(f"  learners here: {', '.join(here) or '-'}" + (f"  (left: {', '.join(gone)})" if gone else ""))
                    cp = d.get("currentPush")
                    if cp:
                        show_question(cp)
                        # back after a drop: results / correct answer the PC showed while this client was away
                        opts = cp.get("options") or []
                        if cp.get("results"):
                            r = cp["results"]
                            rows = ", ".join(f"{opts[i] if i < len(opts) else i + 1}: {n}" for i, n in enumerate(r.get("counts") or [])) \
                                or ", ".join(f"{w}: {n}" for w, n in r.get("top") or [])
                            say(f"  results: {r.get('total')} answer(s)  {rows}")
                        for t in cp.get("textAnswers") or []:
                            say(f"  {t.get('name')}: {t.get('text')}")
                        if cp.get("answerRevealed"):
                            say("  correct answer: " + ", ".join(opts[i] if i < len(opts) else str(i + 1) for i in cp.get("correct") or []))
                elif e == "SESSION_STARTED":
                    say("  >> the survey has started")
                elif e == "QUESTION_PUSHED":
                    show_question(d)
                elif e == "SUBMIT_ANSWER_RESULT":
                    say("  >> Response recorded" if f.get("status") == "RECORDED"
                        else f"  >> Not recorded: {(f.get('error') or {}).get('code')}")
                elif e == "ANSWERS_STOPPED":
                    say("  >> responses closed")
                elif e == "ANSWERS_RESUMED":
                    say("  >> responses open again")
                elif e in ("RESULTS_SHOWN", "LIVE_RESULTS"):
                    p = state["push"] or {}
                    opts = p.get("options") or []
                    if d.get("counts"):
                        rows = ", ".join(f"{opts[i] if i < len(opts) else i + 1}: {n}" for i, n in enumerate(d["counts"]))
                    elif d.get("top"):
                        rows = ", ".join(f"{w}: {n}" for w, n in d["top"])
                    else:
                        rows = ""
                    say(f"  {'results' if e == 'RESULTS_SHOWN' else 'live'}: {d.get('total')} answer(s)  {rows}")
                elif e == "ANSWER_REVEALED":
                    opts = (state["push"] or {}).get("options") or []
                    say("  correct answer: " + ", ".join(opts[i] if i < len(opts) else str(i + 1) for i in d.get("correct", [])))
                elif e == "PARTICIPANT_JOINED":
                    say(f"  + {d.get('name')} joined (pod {d.get('pod')}), {d.get('connected')} connected")
                elif e == "PARTICIPANT_LEFT":
                    say(f"  - {d.get('name')} left ({d.get('reason')}), {d.get('connected')} connected")
                elif e == "LIVE_STATS":
                    say(f"  live: question reached {d.get('delivered')}, answered {d.get('answered')}, connected {d.get('connected')}")
                elif e == "PUSH_QUESTION_RESULT":
                    state["push"] = dict(state.get("pending") or {}, pushId=d.get("pushId"))
                    say(f"  >> pushed {d.get('pushId')}")
                elif e == "LIVE_TEXT_ANSWERS":
                    for it in d.get("items", []):
                        say(f"  text from {it.get('name')}: {it.get('text')}")
                elif e == "COORDINATOR_AWAY":
                    say("  >> coordinator reconnecting, please wait")
                elif e == "COORDINATOR_BACK":
                    say("  >> coordinator is back")
                elif e == "SESSION_ENDED":
                    say(f"  >> survey ended ({d.get('reason')})")

        def show_question(q):
            state["push"] = q
            say(f"\n  QUESTION {q.get('pushId')}: {q.get('text')}")
            for i, o in enumerate(q.get("options") or []):
                say(f"    {i + 1}. {o}")
            if not a.pc:
                hint = {"SINGLE": "type a number", "MULTI": "type numbers like 1,3",
                        "WORD_CLOUD": "type 1-3 words separated by commas", "TEXT": "type your answer"}
                say(f"  ({hint.get(q.get('type'), 'type your answer')} and press Enter)")

        async def writer():
            loop = asyncio.get_running_loop()
            while True:
                line = await loop.run_in_executor(None, sys.stdin.readline)
                if not line:
                    return
                line = line.strip()
                if not line:
                    continue
                if line == "quit":
                    await ws.close()
                    return
                p = state["push"]
                if a.pc:
                    if line.startswith("push "):
                        body = line[5:]
                        text, _, opts = body.partition("?")
                        options = [o.strip() for o in opts.split("|") if o.strip()]
                        q = {"type": "SINGLE", "text": text.strip() + "?", "options": options} if options \
                            else {"type": "TEXT", "text": body.strip(), "maxChars": 500}
                        state["pending"] = q
                        await send("PUSH_QUESTION", {"question": q})
                    elif line in ("stop", "resume", "show", "reveal") and p:
                        ev = {"stop": "STOP_ANSWERS", "resume": "RESUME_ANSWERS", "show": "SHOW_RESULTS",
                              "reveal": "REVEAL_ANSWER"}[line]
                        await send(ev, {"pushId": p["pushId"]})
                    elif line == "end":
                        await send("END_SESSION")
                    else:
                        say("  commands: push <question>? a | b | c   stop  resume  show  reveal  end  quit")
                elif p:
                    t = p.get("type")
                    if t in ("SINGLE", "MULTI"):
                        try:
                            choice = [int(x) - 1 for x in line.replace(" ", "").split(",")]
                        except ValueError:
                            say("  type the option number(s)")
                            continue
                        await send("SUBMIT_ANSWER", {"pushId": p["pushId"], "choice": choice})
                    elif t == "WORD_CLOUD":
                        await send("SUBMIT_ANSWER", {"pushId": p["pushId"], "words": [w.strip() for w in line.split(",")]})
                    else:
                        await send("SUBMIT_ANSWER", {"pushId": p["pushId"], "text": line})
                else:
                    say("  no question yet")

        done, pending = await asyncio.wait([asyncio.create_task(reader()), asyncio.create_task(writer())],
                                           return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
