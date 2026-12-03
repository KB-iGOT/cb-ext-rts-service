// k6 WebSocket load test for cb-ext-rts-service.
//
// Every k6 VU is ONE WebSocket = one person. VUs are grouped into sessions of (1 PC + LEARNERS learners):
//   PC       -> joins first (that starts the session), pushes a SINGLE-choice question every PUSH_EVERY s,
//               stops answers after ANSWER_WINDOW s, ends the session at the end
//   learners -> answer every question after a random 1-5 s think time
// Users connect spread over RAMP_S seconds (PC of each session first), so a kubectl port-forward is not flooded.
// Questions start only when everyone has connected, so every learner should receive every question.
//
// Run (k6 in Docker, nothing to install), with the service reachable on localhost:8080:
//   docker run --rm -i --network host -e SESSIONS=2 grafana/k6 run - < scripts/k6-rts-load.js
//
// Env vars (defaults): WS_URL (ws://localhost:8080/ws)  STATS_URL (http://localhost:8080/stats)
//   SESSIONS (2)  LEARNERS (199)  RAMP_S (30)  DURATION_S (120, after the ramp)  PUSH_EVERY (20)
//   ANSWER_WINDOW (10)  PREFIX (K6)
import ws from 'k6/ws';
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const WS_URL = __ENV.WS_URL || 'ws://localhost:8080/ws';
const STATS_URL = __ENV.STATS_URL || 'http://localhost:8080/stats';
const SESSIONS = parseInt(__ENV.SESSIONS || '2');
const LEARNERS = parseInt(__ENV.LEARNERS || '199');
const RAMP_S = parseInt(__ENV.RAMP_S || '30');
const DURATION_S = parseInt(__ENV.DURATION_S || '120');
const PUSH_EVERY = parseInt(__ENV.PUSH_EVERY || '20');
const ANSWER_WINDOW = parseInt(__ENV.ANSWER_WINDOW || '10');
const PREFIX = __ENV.PREFIX || 'K6';
const GROUP = LEARNERS + 1;
const TOTAL = SESSIONS * GROUP;

export const options = {
  scenarios: {
    rts: { executor: 'per-vu-iterations', vus: TOTAL, iterations: 1, maxDuration: `${RAMP_S + DURATION_S + 60}s` },
  },
  thresholds: {
    ws_connecting: ['p(95)<2000'],
    rts_push_to_learner_ms: ['p(95)<500'],
    rts_answer_rtt_ms: ['p(95)<500'],
    rts_answers_not_recorded: ['count<1'],
    rts_unexpected_closes: ['count<1'],
    rts_server_errors: ['count<1'],
  },
};

const pushToLearner = new Trend('rts_push_to_learner_ms', true);
const answerRtt = new Trend('rts_answer_rtt_ms', true);
const pushes = new Counter('rts_questions_pushed');
const questionsReceived = new Counter('rts_questions_received');
const answersRecorded = new Counter('rts_answers_recorded');
const answersNotRecorded = new Counter('rts_answers_not_recorded');
const unexpectedCloses = new Counter('rts_unexpected_closes');
const serverErrors = new Counter('rts_server_errors');

export default function () {
  const i = __VU - 1;
  const session = Math.floor(i / GROUP);
  const isPc = i % GROUP === 0;
  const code = `${PREFIX}${String(session).padStart(5, '0')}`;
  const userId = isPc ? `${code}-pc` : `${code}-u${i % GROUP}`;
  const role = isPc ? 'COORDINATOR' : 'PARTICIPANT';
  const url = `${WS_URL}?rtsCode=${code}&userId=${userId}&role=${role}&name=${userId}`;

  // spread connections over RAMP_S: all PCs in the first 10 % of the ramp, learners after
  const slot = isPc ? (session / SESSIONS) * 0.1 : 0.1 + 0.9 * ((session * LEARNERS + (i % GROUP) - 1) / (SESSIONS * LEARNERS));
  const myDelay = slot * RAMP_S;
  sleep(myDelay);

  let seq = 0;
  let closing = false;
  const sentAt = {};

  const res = ws.connect(url, null, (socket) => {
    const send = (event, data) => {
      const requestId = `${userId}-${++seq}`;
      sentAt[requestId] = Date.now();
      socket.send(JSON.stringify({ event, requestId, data: data || {} }));
    };

    socket.on('open', () => {
      if (isPc) {
        // first question once every learner has connected; then one every PUSH_EVERY s
        const firstPush = (RAMP_S - myDelay + 5) * 1000;
        let n = 0;
        const push = () => {
          n++;
          send('PUSH_QUESTION', {
            questionId: `K6Q-${n}`,
            question: { type: 'SINGLE', mode: 'GRADED', text: `k6 question ${n}`,
              options: ['A', 'B', 'C', 'D'].map((t, i) => ({ id: 'o' + (i + 1), text: t })), correctOptionIds: ['o1'] },
          });
        };
        socket.setTimeout(() => {
          push();
          socket.setInterval(push, PUSH_EVERY * 1000);
        }, firstPush);
      }
      // everyone leaves at the same moment: end of ramp + DURATION_S (learners 2 s after the PC ends)
      const leaveAt = (RAMP_S - myDelay + DURATION_S) * 1000 + (isPc ? 0 : 2000);
      socket.setTimeout(() => {
        closing = true;
        if (isPc) send('END_SESSION');
        socket.close();
      }, leaveAt);
    });

    socket.on('message', (raw) => {
      const f = JSON.parse(raw);
      if (f.event === 'ERROR') {
        serverErrors.add(1);
        console.warn(`${userId}: ${f.error && f.error.code}`);
      }
      if (f.event === 'SESSION_ENDED') closing = true;
      if (isPc && f.event === 'PUSH_QUESTION_RESULT' && f.status === 'OK') {
        pushes.add(1);
        const pushId = f.data.pushId;
        socket.setTimeout(() => send('STOP_ANSWERS', { pushId }), ANSWER_WINDOW * 1000);
      }
      if (!isPc && f.event === 'QUESTION_PUSHED') {
        questionsReceived.add(1);
        if (f.ts) pushToLearner.add(Date.now() - f.ts);
        const q = f.data;
        socket.setTimeout(() => send('SUBMIT_ANSWER', { pushId: q.pushId, choice: [q.options[Math.floor(Math.random() * q.options.length)].id] }),
          1000 + Math.random() * 4000);
      }
      if (f.event === 'SUBMIT_ANSWER_RESULT') {
        if (sentAt[f.requestId]) answerRtt.add(Date.now() - sentAt[f.requestId]);
        if (f.status === 'RECORDED') answersRecorded.add(1);
        else answersNotRecorded.add(1);
      }
    });

    socket.on('close', () => {
      if (!closing) unexpectedCloses.add(1);
    });
  });

  check(res, { 'connected (HTTP 101)': (r) => r && r.status === 101 });
}

// After the run: the pod's own numbers (what decides capacity)
export function teardown() {
  const r = http.get(STATS_URL);
  if (r.status !== 200) {
    console.warn(`could not read ${STATS_URL}: HTTP ${r.status}`);
    return;
  }
  const s = r.json();
  console.log(`POD ${s.pod}: peak sockets ${s.connections.peak}, cpus ${s.cpusVisibleToJvm}, `
    + `heap ${s.memoryMb.heapUsed}/${s.memoryMb.heapMax} MB, answers recorded ${s.totals.answersRecorded}, `
    + `slow clients dropped ${s.totals.slowClientsDropped}, idle closed ${s.totals.idleClosed}`);
}
