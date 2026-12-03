#!/usr/bin/env bash
# Shows what Redis holds for one survey, with docker compose's Redis.
#   scripts/redis-peek.sh DEMO-1104            once
#   watch -n 1 scripts/redis-peek.sh DEMO-1104 refreshed every second
set -euo pipefail
code="${1:?usage: $0 <survey code>}"
cd "$(dirname "$0")/.."
# stdin from /dev/null: otherwise docker would read the input of the loop below
r() { docker compose exec -T redis redis-cli "$@" </dev/null; }
# a list, or "(none)"
list() { out=$(cat); [ -n "$(echo "$out" | tr -d '[:space:]')" ] && echo "$out" || echo "   (none)"; }
k="rts:{$code}"

echo "== survey $code: state (room)"
r HGETALL "$k:room" | paste - - | grep -v '^q' || true
echo "   current question: $(r HGET "$k:room" q)"
echo "   expires in: $(r TTL "$k:room") s"
echo
echo "== who may join (roster)";            r HGETALL "$k:roster" | paste - - | list
echo "== learners connected now (userId -> open tabs)"; r HGETALL "$k:conn" | paste - - | list
echo "== everyone who joined (userId -> name)";         r HGETALL "$k:names" | paste - - | list
echo "== PC connections";                   r SMEMBERS "$k:pcs" | list

push=$(r HGET "$k:room" pushId)
if [ -n "$push" ]; then
  echo
  echo "== current question $push"
  echo "   answered by: $(r SMEMBERS "$k:$push:ans" | paste -sd' ')"
  echo "   counts:      $(r HGETALL "$k:$push:cnt" | paste -sd' ')   (c0 = option 1, c1 = option 2, ...)"
  echo "   delivered:   $(r HGETALL "$k:$push:dlv" | paste -sd' ')   failed: $(r SMEMBERS "$k:$push:dlvf" | paste -sd' ')"
  echo "   word cloud:  $(r ZREVRANGE "$k:$push:words" 0 9 WITHSCORES | paste -sd' ')"
  echo "   text answers:"; r LRANGE "$k:$push:texts" 0 -1 | sed 's/^/     /' | list
fi

echo
echo "== pods (instance -> seconds since last heartbeat)"
now=$(($(date +%s%3N)))
r ZRANGE rts:pods 0 -1 WITHSCORES | paste - - | while read -r pod at; do
  echo "   $pod  $(( (now - ${at%.*}) / 1000 )) s ago   sockets: $(r HLEN "rts:pod:{$pod}:conns")"
done
echo "== paused surveys (code -> paused at)"; r ZRANGE rts:paused 0 -1 WITHSCORES | paste - - | list
echo "== join passes waiting to be used: $(r --scan --pattern 'rts:pass:*' | wc -l)"
echo "== pods listening to this survey's channel: $(r PUBSUB NUMSUB "rts:room:{$code}" | tail -1)"
