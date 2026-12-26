#!/usr/bin/env bash
# Shows a leader failing under load. Numbered writes go to the Compose cluster without pause while its leader is
# stopped and a new server, node4, takes the place. Then every acknowledged write is read back.
# It takes about 40 seconds. Watch it on Grafana, http://localhost:3000. The cluster keeps running afterwards.
set -euo pipefail
cd "$(dirname "$0")/.."
# A project of its own, so it never touches a cluster you started. That one has to be stopped, as the ports are the same.
export COMPOSE_PROJECT_NAME=quorum-kv-demo
export COMPOSE_PROFILES=spare # so that "down" removes node4 too
work=$(mktemp -d)
cleanup() {
  touch "$work/stop"
  docker rm -f quorum-kv-load >/dev/null 2>&1 || true
  wait
  rm -rf "$work"
}
trap cleanup EXIT

say() {
  local ms=$((($(date +%s%N) - began) / 1000000))
  printf '%3d.%ds  %s\n' $((ms / 1000)) $((ms % 1000 / 100)) "$*"
}
ask() { curl -fsS -m 2 -X POST "127.0.0.1:$1/kv" -d "$2" 2>/dev/null; }
find_leader() {
  for _ in $(seq 150); do
    for i in 1 2 3 4; do
      if curl -fsS -m 2 "127.0.0.1:800$i/status" 2>/dev/null | grep -q '"state":"leader"'; then leader=$i; return; fi
    done
    sleep 0.1
  done
  echo "no leader after 15 seconds" >&2
  exit 1
}
# Writes demo-1, demo-2, ... one at a time and notes when each was acknowledged. A number is retried until it is.
writer() {
  local port=8001 n=1
  while [ ! -e "$work/stop" ]; do
    if ask "$port" "{\"kind\":\"put\",\"key\":\"demo-$n\",\"value\":\"$n\"}" >/dev/null; then
      echo "$(date +%s%N) $n" >>"$work/acknowledged"
      n=$((n + 1))
    else
      port=$((port == 8004 ? 8001 : port + 1))
    fi
  done
}

docker compose down -v --timeout 5 >/dev/null 2>&1
docker compose up -d --quiet-pull node1 node2 node3 prometheus grafana 2>"$work/up" || { cat "$work/up" >&2; exit 1; }
began=$(date +%s%N)
find_leader
say "three nodes are up and node$leader leads"
docker run -d --rm --name quorum-kv-load --network host quorum-kv bench -clients 8 -reads 50 -duration 10m \
  -urls http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003 >/dev/null
writer &
writing=$!
say "8 clients read and write, and one more writes demo-1, demo-2, ..."
sleep "${WARMUP:-15}"

gone=$leader
say "stopping node$gone, the leader"
stopped=$(date +%s%N)
docker compose stop --timeout 10 "node$gone" 2>/dev/null
find_leader
say "node$leader leads now"
sleep 5
docker compose up -d node4 2>/dev/null
docker compose exec -T "node$leader" /qkv member remove "$gone" >/dev/null
docker compose exec -T "node$leader" /qkv member add 4 node4:7000 >/dev/null
say "node$gone is removed and node4, a new server, has taken its place"
sleep "${AFTER:-10}"
touch "$work/stop"
wait "$writing"

# One connection reads everything back from the leader, one key per line.
count=$(tail -1 "$work/acknowledged" | cut -d' ' -f2)
find_leader
for n in $(seq "$count"); do
  [ "$n" = 1 ] || echo next
  printf 'url = "http://127.0.0.1:800%s/kv"\ndata = "{\\"kind\\":\\"get\\",\\"key\\":\\"demo-%s\\"}"\nsilent\n' "$leader" "$n"
done >"$work/reads"
found=$(curl -K "$work/reads" | awk -v FS='"value":"' '{ split($2, v, "\""); if (v[1] == NR) n++ } END { print n + 0 }')
pause=$(awk -v s="$stopped" 'NR > 1 && $1 > s && $1 - last > max { max = $1 - last } { last = $1 } END { printf "%.0f", max / 1000000 }' "$work/acknowledged")
say "longest pause between acknowledged writes after the leader stopped: $pause ms"
say "$found of $count acknowledged writes read back"
echo "The cluster is still running. Remove it with: docker compose -p $COMPOSE_PROJECT_NAME --profile spare down -v"
[ "$found" = "$count" ]
