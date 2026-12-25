#!/usr/bin/env bash
# Starts the Compose cluster, writes through it, stops the leader the way an
# orchestrator does, and checks that the write survives and writes continue.
# Then replaces the stopped node with a new one while the cluster runs.
set -euo pipefail
cd "$(dirname "$0")/.."
# A project of its own, so cleaning up never touches a cluster you started.
export COMPOSE_PROJECT_NAME=quorum-kv-smoke
export COMPOSE_PROFILES=spare # or "down" would leave node4 running
trap 'docker compose down -v --timeout 5 >/dev/null 2>&1' EXIT

# op KIND KEY [VALUE] sets reply to the answer of whichever node leads,
# retrying for up to 15 seconds. A retried put may apply twice, which does no
# harm here.
op() {
  local body="{\"kind\":\"$1\",\"key\":\"$2\",\"value\":\"${3:-}\"}" port out
  for _ in $(seq 75); do
    for port in 8001 8002 8003 8004; do
      if out=$(curl -fsS -m 2 -X POST "127.0.0.1:$port/kv" -d "$body" 2>/dev/null); then
        reply=$out
        return
      fi
    done
    sleep 0.2
  done
  echo "FAIL: $1 $2 got no answer" >&2
  docker compose logs --tail 20 >&2
  exit 1
}

find_leader() {
  for _ in $(seq 75); do
    for i in 1 2 3 4; do
      if curl -fsS -m 2 "127.0.0.1:800$i/status" 2>/dev/null | grep -q '"state":"leader"'; then leader=$i; return; fi
    done
    sleep 0.2
  done
  echo "FAIL: no leader" >&2
  exit 1
}

docker compose up -d --quiet-pull node1 node2 node3
op put city Houston
find_leader
echo "leader is node$leader; stopping it"
docker compose stop --timeout 10 "node$leader" 2>/dev/null
code=$(docker inspect -f '{{.State.ExitCode}}' "$(docker compose ps -aq "node$leader")")
[ "$code" = 0 ] || { echo "FAIL: node$leader exited with $code after SIGTERM"; exit 1; }
op get city
[[ $reply == *Houston* ]] || { echo "FAIL: read back $reply"; exit 1; }
op put city Austin

gone=$leader
find_leader
docker compose up -d node4 2>/dev/null
docker compose exec -T "node$leader" /qkv member remove "$gone"
docker compose exec -T "node$leader" /qkv member add 4 node4:7000
# With two members stopped or removed out of the first three, only a node4
# that really holds the data can complete a majority of the new three.
for i in 1 2 3; do
  if [ "$i" != "$gone" ] && [ "$i" != "$leader" ]; then docker compose stop --timeout 10 "node$i" 2>/dev/null; fi
done
op get city
[[ $reply == *Austin* ]] || { echo "FAIL: read back $reply"; exit 1; }
op put city Dallas
echo "PASS: clean exit on SIGTERM, no acknowledged write lost, and node4 took over from node$gone while the cluster ran"
