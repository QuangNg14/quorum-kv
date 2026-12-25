#!/usr/bin/env bash
# Deploys to the current kubectl context, in a namespace of its own, deletes
# the leader pod and checks that the data survives, then grows the cluster to
# four members. Needs the quorum-kv image to be available to the cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
ns=quorum-kv-smoke
k() { kubectl -n "$ns" "$@"; }
kubectl create namespace "$ns"
trap 'kubectl delete namespace "$ns" --wait=false >/dev/null' EXIT
k apply -f deploy/k8s/quorum-kv.yaml
k rollout status statefulset/qkv --timeout=120s

# request POD BODY prints the reply, or nothing if the pod did not lead.
request() {
  kubectl -n "$ns" port-forward "pod/$1" 18000:8000 >/dev/null 2>&1 & # not k: killing a function leaves kubectl running
  forward=$!
  for _ in $(seq 50); do (echo >/dev/tcp/127.0.0.1/18000) 2>/dev/null && break; sleep 0.1; done
  curl -fsS -m 3 "127.0.0.1:18000$2" ${3:+-X POST -d "$3"} 2>/dev/null || true
  kill "$forward" 2>/dev/null || true
  wait "$forward" 2>/dev/null || true
}
leader() {
  for _ in $(seq 30); do
    for i in 1 2 3 4; do
      if [[ $(request "qkv-$i" /status) == *'"state":"leader"'* ]]; then echo "qkv-$i"; return; fi
    done
    sleep 1
  done
  echo "FAIL: no leader" >&2
  return 1
}

first=$(leader)
[[ $(request "$first" /kv '{"kind":"put","key":"city","value":"Houston"}') == *'"ok":true'* ]] || { echo "FAIL: write"; exit 1; }
k delete pod "$first"
second=$(leader)
reply=$(request "$second" /kv '{"kind":"get","key":"city"}')
[[ $reply == *Houston* ]] || { echo "FAIL: read back '$reply'"; exit 1; }
k rollout status statefulset/qkv --timeout=120s

k scale statefulset/qkv --replicas=4
k wait --for=jsonpath='{.status.phase}'=Running pod/qkv-4 --timeout=120s
k exec "$(leader)" -- /qkv member add 4 qkv-4.qkv-peers:7000
k rollout status statefulset/qkv --timeout=120s
reply=$(request qkv-4 /status)
[[ $reply == *'"id":4,"addr":"qkv-4'* ]] || { echo "FAIL: qkv-4 reports '$reply'"; exit 1; }
echo "PASS: $first was deleted while leader, $second served the acknowledged write, and qkv-4 joined and became ready"
