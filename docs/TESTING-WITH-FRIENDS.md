# Testing a Real Time Survey with friends

One person is the **PC** (coordinator), everyone else is a **learner**. Everyone opens the same page and types the
same **survey code**. When the PC joins, the survey starts.

## Option A: on your laptop, friends on the same Wi-Fi (quickest)

Needs only Docker on your laptop. Friends need only a browser (phone or laptop).

1. Start everything (Redis + two copies of the service + nginx in front of them):

   ```bash
   cd cb-ext-rts-service && docker compose up --build -d
   ```

   First time: about 2 minutes. Check: `curl localhost:8080/actuator/health` shows `{"status":"UP"}`.

2. Find your laptop's address on the Wi-Fi: `hostname -I` (Linux), `ipconfig` (Windows), or System Settings →
   Wi-Fi (Mac). Example: `192.168.0.7`.

3. Send friends the link: **`http://192.168.0.7:8000`**. That is nginx in front of both copies (like the
   Kubernetes Service): each person lands on `pod-a` or `pod-b` by itself and they are all in the same survey.
   `:8080` and `:8081` still go straight to one pod if you want to choose.

4. Everyone: open the link, type the survey code (e.g. `FRIENDS1`) and their name, choose **a learner**, Join.
   They see "Waiting for the coordinator".

5. You (PC): open `http://localhost:8080`, same code, your name, choose **the coordinator**, Join.
   Everyone's screen changes to "Survey is live", and the PC sees who joins.

6. Run the test (below). When done: `docker compose down`.

If friends cannot open the link: they must be on the **same Wi-Fi**, and your firewall must allow port 8000 (and
8080/8081 if used): `sudo ufw allow 8000/tcp` on Ubuntu. Office VPNs and guest Wi-Fi often block this.

## Option B: in the dev environment (friends anywhere)

1. Push the code, build the image in Jenkins, deploy with the igot-deploy chart.
2. On the deployment set `REDIS_HOST`, `REDIS_PORT`, `REDIS_PASSWORD` (dev Redis from DevOps). Redis is required.
3. Ask DevOps for an ingress route `/rts/` → `cb-ext-rts-service:8080` with WebSocket upgrade headers and a 3600 s
   read timeout (nginx block in the team notes).
4. Friends open **`https://<dev-domain>/rts/`**. The page connects to `wss://<dev-domain>/rts/ws` by itself.

## Joining from a terminal instead of a browser

```bash
pip install websockets
python3 scripts/rts_terminal.py --server ws://192.168.0.7:8080 --code FRIENDS1 --name "Ravi Kumar"
```

The PC can also use it: add `--pc`, then type `push Best day? Mon | Tue | Wed`, `stop`, `show`, `reveal`, `end`.
For dev use `--server wss://<dev-domain>/rts`.

## The end-to-end test (about 10 minutes)

| # | Who does what | What everyone should see |
|---|---|---|
| 1 | 3-4 friends join **before** the PC | "Waiting for the coordinator" |
| 2 | PC joins | Learners: "Survey is live". PC: connected count |
| 3 | The other friends join | PC: each name appears with the pod they are on |
| 4 | PC pushes a single-choice question with a correct option (e.g. `1`) | Every learner sees the question at the same moment |
| 5 | Learners tap an answer | "Response recorded". PC: "answered" goes up, live bars move |
| 6 | One learner taps again | Buttons are locked: one answer per person |
| 7 | PC: **Stop answers**; a late learner tries | "Responses closed" |
| 8 | PC: **Show results**, then **Reveal answer** | Everyone sees the same bars; the correct option turns green |
| 9 | PC pushes a **word cloud**; learners type words | Live word counts on the PC |
| 10 | One learner closes the tab | PC: name crossed out ("left") |
| 11 | That learner opens the link again (same name) | Back in, sees the current question and "already answered" if they had answered |
| 12 | PC turns off Wi-Fi for 20 s, then on, and re-joins | Learners: "Coordinator reconnecting…", then live again |
| 13 | PC: **End survey for everyone** | Everyone: "Survey ended" |

Sign-in in this demo: the page gets a join pass for you before it connects (`POST /rts/v1/join`), and the first person to
choose **the coordinator** for a code becomes its PC; anyone else choosing coordinator for that code joins it as a
learner (a PC can attend another PC's survey). If your connection drops, the page reconnects by itself with a new join
pass to the same survey: no need to join again.

Each screen shows `pod: …` at the top: friends on different pods are in the same survey, which is the Redis
store at work. To show a pod going away: `docker compose stop rts-pod-a` while a question is live; its people
are disconnected and, rejoining the same `:8000` link with the same name, land on `pod-b` with the same question
and their answer kept. `docker compose start rts-pod-a` brings it back (about 15 s) for new joins. "Messages from the server" at the bottom shows the raw messages if something looks wrong.
