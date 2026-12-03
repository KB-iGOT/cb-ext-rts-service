#!/usr/bin/env bash
# Load test of cb-ext-rts-service in the dev cluster.
#
# Deploys, next to (never on top of) the real service: a load-test copy of the service (cb-ext-rts-service-loadtest,
# RTS_AUTH_MODE=dev: no join passes), a throwaway Redis for it, and the load generator (loadgen/). Then runs a
# smoke test or a capacity ramp from this machine through one port-forward, and cleans up.
#
#   NAMESPACE=<ns> REGISTRY=<registry> scripts/dev-loadtest.sh build-loadgen   # once: build + push the loadgen image
#   NAMESPACE=<ns> REGISTRY=<registry> scripts/dev-loadtest.sh deploy
#   NAMESPACE=<ns> scripts/dev-loadtest.sh smoke        # fixed load for DURATION seconds, a line every 10 s
#   NAMESPACE=<ns> scripts/dev-loadtest.sh ramp         # more surveys step by step until a limit breaks (CSV)
#   NAMESPACE=<ns> scripts/dev-loadtest.sh status
#   NAMESPACE=<ns> scripts/dev-loadtest.sh cleanup      # delete everything this script deployed
#
# Settings (environment, defaults in brackets):
#   deploy:  TAG [poc]  SERVICE_IMAGE [$REGISTRY/cb-ext-rts-service:$TAG]  LOADGEN_IMAGE [$REGISTRY/cb-ext-rts-loadgen:$TAG]
#            REPLICAS [1]  CPU [1]  MEMORY [2Gi]  (per pod; requests == limits)
#            REDIS [bundled]: a throwaway Redis in the namespace (REDIS_IMAGE [redis:7]); or REDIS=external with
#            REDIS_HOST, REDIS_PORT [6379], REDIS_PASSWORD to load a real Redis (only one nobody else depends on)
#   smoke:   SESSIONS [10] surveys x LEARNERS [199] learners + 1 PC each, DURATION [300] s,
#            INTERVAL [30] s between questions, ANSWER_WINDOW [10] s, QUESTION_TYPE [MIX], CONNECT_RATE [500]/s
#   ramp:    START [20]  STEP [20]  MAX [300] surveys, HOLD [90] s per step, CSV [dev-capacity-<time>.csv]
#   LOADGEN_URL: use this load generator instead of port-forwarding (e.g. http://localhost:7017 for a local run)
#   WS_URL / TARGET_HTTP: the service as the load generator sees it [the load-test Service in NAMESPACE]
set -euo pipefail
cd "$(dirname "$0")/.."

cmd="${1:-help}"
TAG="${TAG:-poc}"
REPLICAS="${REPLICAS:-1}" CPU="${CPU:-1}" MEMORY="${MEMORY:-2Gi}"
REDIS="${REDIS:-bundled}" REDIS_IMAGE="${REDIS_IMAGE:-redis:7}" REDIS_PORT="${REDIS_PORT:-6379}"
SESSIONS="${SESSIONS:-10}" LEARNERS="${LEARNERS:-199}" DURATION="${DURATION:-300}"
INTERVAL="${INTERVAL:-30}" ANSWER_WINDOW="${ANSWER_WINDOW:-10}" QUESTION_TYPE="${QUESTION_TYPE:-MIX}"
CONNECT_RATE="${CONNECT_RATE:-500}"
START="${START:-20}" STEP="${STEP:-20}" MAX="${MAX:-300}" HOLD="${HOLD:-90}"
CSV="${CSV:-dev-capacity-$(date +%Y%m%d-%H%M).csv}"
SVC=cb-ext-rts-service-loadtest

die() { echo "error: $*" >&2; exit 1; }
need() { command -v "$1" >/dev/null || die "$1 is not installed"; }
k() { kubectl -n "$NAMESPACE" "$@"; }

# the cluster is needed unless a load generator URL and the service URLs are all given (a local run)
case "$cmd" in
  deploy|cleanup) [ -n "${NAMESPACE:-}" ] || die "set NAMESPACE" ;;
  smoke|ramp|status)
    [ -n "${NAMESPACE:-}" ] || { [ -n "${LOADGEN_URL:-}" ] && [ -n "${WS_URL:-}" ] && [ -n "${TARGET_HTTP:-}" ]; } \
      || die "set NAMESPACE (or LOADGEN_URL, WS_URL and TARGET_HTTP for a local run)" ;;
esac
WS_URL="${WS_URL:-ws://$SVC.${NAMESPACE:-}.svc.cluster.local:8080/ws}"
TARGET_HTTP="${TARGET_HTTP:-http://$SVC.${NAMESPACE:-}.svc.cluster.local:8080}"
TMP=$(mktemp -d)

# fill the __PLACEHOLDERS__ of a template
render() {
  sed -e "s|__NAMESPACE__|$NAMESPACE|g" -e "s|__REPLICAS__|$REPLICAS|g" -e "s|__CPU__|$CPU|g" \
      -e "s|__MEMORY__|$MEMORY|g" -e "s|__SERVICE_IMAGE__|$SERVICE_IMAGE|g" -e "s|__LOADGEN_IMAGE__|$LOADGEN_IMAGE|g" \
      -e "s|__REDIS_HOST__|$REDIS_HOST|g" -e "s|__REDIS_PORT__|$REDIS_PORT|g" -e "s|__REDIS_IMAGE__|$REDIS_IMAGE|g" "$1"
}

# LG = the load generator's URL: LOADGEN_URL, or a port-forward to the loadgen pod. Runs in this shell (not in
# $(...)), so the port-forward lives until the script exits; on exit: stop a run we started, end the port-forward.
PF_PID="" STARTED="" LG=""
cleanup_on_exit() {
  if [ -n "$STARTED" ]; then curl -s -X POST "$LG/loadtest/stop" >/dev/null || true; fi
  if [ -n "$PF_PID" ]; then kill "$PF_PID" 2>/dev/null || true; fi
  rm -rf "$TMP"
}
trap cleanup_on_exit EXIT
connect_loadgen() {
  if [ -n "${LOADGEN_URL:-}" ]; then LG="$LOADGEN_URL"; return; fi
  need kubectl
  k port-forward deploy/cb-ext-rts-loadgen 7017:7017 >/dev/null 2>&1 &
  PF_PID=$!
  for _ in $(seq 1 20); do curl -sf localhost:7017/loadtest/status >/dev/null && break; sleep 1; done
  curl -sf localhost:7017/loadtest/status >/dev/null || die "load generator not reachable (port-forward failed; deployed?)"
  LG="http://localhost:7017"
}

case "$cmd" in
  build-loadgen)
    need mvn; need docker
    LOADGEN_IMAGE="${LOADGEN_IMAGE:-${REGISTRY:?set REGISTRY}/cb-ext-rts-loadgen:$TAG}"
    mvn -q -f loadgen/pom.xml package -DskipTests
    docker build -t "$LOADGEN_IMAGE" loadgen/
    docker push "$LOADGEN_IMAGE"
    echo "pushed $LOADGEN_IMAGE"
    ;;

  deploy)
    need kubectl
    SERVICE_IMAGE="${SERVICE_IMAGE:-${REGISTRY:?set REGISTRY (or SERVICE_IMAGE and LOADGEN_IMAGE)}/cb-ext-rts-service:$TAG}"
    LOADGEN_IMAGE="${LOADGEN_IMAGE:-$REGISTRY/cb-ext-rts-loadgen:$TAG}"
    if [ "$REDIS" = bundled ]; then
      REDIS_HOST=cb-ext-rts-loadtest-redis REDIS_PASSWORD=""
      render k8s/loadtest/redis.yaml | k apply -f -
      k rollout status deploy/cb-ext-rts-loadtest-redis --timeout=180s
    else
      [ -n "${REDIS_HOST:-}" ] || die "REDIS=external needs REDIS_HOST (and REDIS_PASSWORD if it has one)"
    fi
    # the Redis password goes into a Secret, never into a file
    k create secret generic cb-ext-rts-loadtest-redis --from-literal=password="${REDIS_PASSWORD:-}" \
      --dry-run=client -o yaml | k apply -f -
    render k8s/loadtest/service.yaml | k apply -f -
    render k8s/loadtest/loadgen.yaml | k apply -f -
    k rollout status deploy/$SVC --timeout=300s
    k rollout status deploy/cb-ext-rts-loadgen --timeout=300s
    k get pods -l 'app in (cb-ext-rts-service-loadtest,cb-ext-rts-loadgen,cb-ext-rts-loadtest-redis)' -o wide
    echo "deployed: $REPLICAS x $SVC ($CPU CPU, $MEMORY), Redis: ${REDIS_HOST}:$REDIS_PORT"
    ;;

  smoke)
    need curl; need python3
    connect_loadgen
    body=$(printf '{"targetWsUrl":"%s","targetHttpUrl":"%s","sessions":%s,"learnersPerSession":%s,"questionIntervalSec":%s,"answerWindowSec":%s,"questionType":"%s","connectRatePerSec":%s,"codePrefix":"SMOKE"}' \
      "$WS_URL" "$TARGET_HTTP" "$SESSIONS" "$LEARNERS" "$INTERVAL" "$ANSWER_WINDOW" "$QUESTION_TYPE" "$CONNECT_RATE")
    curl -sf -X POST "$LG/loadtest/start" -H 'Content-Type: application/json' -d "$body" >/dev/null \
      || die "could not start the run (is one already running? scripts/dev-loadtest.sh status)"
    STARTED=1
    echo "smoke: $SESSIONS surveys x $((LEARNERS + 1)) sockets = $((SESSIONS * (LEARNERS + 1))) sockets, ${DURATION}s, a question every ${INTERVAL}s -> $WS_URL"
    end=$(( $(date +%s) + DURATION ))
    while [ "$(date +%s)" -lt "$end" ]; do
      sleep 10
      curl -sf "$LG/loadtest/status" > "$TMP/status.json" || continue
      curl -sf "$LG/loadtest/target-stats" > "$TMP/pod.json" || echo '{}' > "$TMP/pod.json"
      python3 - "$TMP" <<'PY'
import json, sys
s = json.load(open(sys.argv[1] + "/status.json")); p = json.load(open(sys.argv[1] + "/pod.json"))
c, l = s["connections"], s["latencyMs"]
pt, at = l.get("pushToLearner", {}), l.get("answerRoundTrip", {})
m, r = p.get("memoryMb", {}), p.get("ratesPerSec", {})
print(f"{s['elapsedSec']:>5}s  sockets {c['open']}/{c['expected']}  failed {c['failed']}  dropped {c['closedUnexpectedly']}"
      f"  | push p95 {pt.get('p95', '-')} ms  p99 {pt.get('p99', '-')} ms  answer p95 {at.get('p95', '-')} ms"
      f"  | {p.get('pod', '?')}: cpu {r.get('cpuCoresUsed', '-')} cores  heap {m.get('heapUsed', '-')}/{m.get('heapMax', '-')} MB"
      f"  {m.get('kbPerConnection', '-')} KB/socket")
PY
    done
    python3 - "$TMP" <<'PY'
import json, sys
s = json.load(open(sys.argv[1] + "/status.json")); c, l = s["connections"], s["latencyMs"]
p95 = l.get("pushToLearner", {}).get("p95") or 0
ok = c["open"] == c["expected"] and c["failed"] == 0 and c["closedUnexpectedly"] == 0 and p95 < 500
print("RESULT:", "PASS" if ok else "FAIL",
      f"(all sockets open: {c['open'] == c['expected']}, failed {c['failed']}, dropped {c['closedUnexpectedly']}, push p95 {p95} ms < 500)")
PY
    ;;

  ramp)
    need python3
    connect_loadgen
    echo "ramp: $START surveys, +$STEP per step, up to $MAX, $HOLD s per step -> $CSV"
    python3 scripts/capacity_ramp.py --loadgen "$LG" --ws-url "$WS_URL" --target-http "$TARGET_HTTP" \
      --start "$START" --step "$STEP" --max "$MAX" --hold "$HOLD" --learners "$LEARNERS" \
      --interval "$INTERVAL" --answer-window "$ANSWER_WINDOW" --connect-rate "$CONNECT_RATE" \
      --question-type "$QUESTION_TYPE" --cpu-limit "$CPU" --csv "$CSV"
    ;;

  status)
    connect_loadgen
    curl -s "$LG/loadtest/status" | python3 -m json.tool | head -40
    [ -n "${LOADGEN_URL:-}" ] || k get pods -l 'app in (cb-ext-rts-service-loadtest,cb-ext-rts-loadgen,cb-ext-rts-loadtest-redis)'
    ;;

  cleanup)
    need kubectl
    k delete deploy/$SVC svc/$SVC deploy/cb-ext-rts-loadgen deploy/cb-ext-rts-loadtest-redis \
      svc/cb-ext-rts-loadtest-redis secret/cb-ext-rts-loadtest-redis --ignore-not-found
    echo "removed the load-test service, its Redis and the load generator from $NAMESPACE"
    ;;

  *)
    sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'
    ;;
esac
