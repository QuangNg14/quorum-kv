# quorum-kv

A replicated key-value store that keeps working, and never loses an
acknowledged write, when a minority of its servers crash or are cut off. It is
built in Go on a Raft implementation written from the paper, and checked by a
simulator that breaks the network, the disks and the membership on purpose.

- **Linearizable** reads, writes and compare-and-set. Reads write nothing to
  the log.
- **Live membership changes.** Servers can be added, removed and replaced
  while clients keep writing.
- **0 linearizability violations** in 750 fault-injected histories (407,000
  operations), and every one of 31 bugs injected on purpose was caught.
- **Operable**: Docker Compose and Kubernetes, Prometheus metrics, a Grafana
  dashboard, alerts, probes, mutual TLS and graceful shutdown.

![Grafana dashboard while the leader is stopped and a new server takes its place](docs/dashboard.png)

*The dashboard under load. The leader, node 2, is stopped and replaced by a new
server, node 4. The term rises once: one election.*

```mermaid
flowchart LR
  C[Client] -->|"JSON over HTTP or TLS"| L
  O[Operator] -->|"qkv member add / remove"| L
  subgraph cluster
    L["Leader<br/>one server loop"]
    F1[Follower]
    F2[Follower]
    L -->|"AppendEntries, snapshots<br/>TCP, mutual TLS"| F1
    L --> F2
  end
  L --> D1[("log + snapshot")]
  F1 --> D2[("log + snapshot")]
  F2 --> D3[("log + snapshot")]
  cluster -.->|"/metrics"| P[Prometheus] --> G[Grafana, alerts]
```

A write is acknowledged once a majority has it on disk. One loop iteration
takes every request that is waiting, makes them durable with a single fsync and
sends one message to each follower.

## Try it

**In the browser**, with nothing to install: [![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/QuangNg14/quorum-kv?quickstart=1)

Or here, with Docker. This stops the leader of a cluster while clients write, puts
a new server in its place, and reads back every write that one tracked client had
acknowledged:

```
docker build -t quorum-kv .
./scripts/failover-demo.sh
```

```
  0.0s  three nodes are up and node1 leads
  0.2s  8 clients read and write, and one more writes demo-1, demo-2, ...
 15.2s  stopping node1, the leader
 15.5s  node2 leads now
 21.5s  node1 is removed and node4, a new server, has taken its place
 35.5s  longest pause between acknowledged writes after the leader stopped: 205 ms
 35.5s  2666 of 2666 acknowledged writes read back
```

**One step at a time:**

```
docker compose up -d --build
curl -X POST localhost:8001/kv -d '{"kind":"put","key":"city","value":"Houston"}'
curl -X POST localhost:8001/kv -d '{"kind":"get","key":"city"}'
```

A node that does not lead answers `503` with the leader's URL. Clients use
ports 8001 to 8003, and Grafana is on <http://localhost:3000>. Now replace a
server while it runs, asking the node that leads:

```
docker compose stop node3
docker compose up -d node4
docker compose exec node1 /qkv member remove 3
docker compose exec node1 /qkv member add 4 node4:7000
```

`./scripts/smoke.sh` does all of this on a throwaway cluster and checks that no
acknowledged write is lost.

## Code

- `raft/`: leader election, log replication, membership changes, consistent
  reads, storage and snapshots. Standard library only.
- `kv/`: the state machine (get, put, compare-and-set) with client sessions,
  and the replica that connects it to a Raft node.
- `sim/`: a deterministic, seeded simulator that runs whole clusters through
  network, disk and membership faults, and checks linearizability with
  [Porcupine](https://github.com/anishathalye/porcupine).
- `server/`, `cmd/qkv/`: the node process, a client, and tools that change
  membership and measure throughput, partitions and failover.
- `compose.yaml`, `deploy/`: Compose, Kubernetes, Prometheus and Grafana.

## What it guarantees

Fault model: node processes crash and restart; the network may drop, delay,
reorder and duplicate messages and partition nodes; a crash may tear or
scramble the last write to the log. Nodes are not malicious. Machine power loss
is outside the tested model (see Durability below).

Under that model:

- **Linearizable operations.** Get, Put and CAS take effect atomically at
  some point between request and response.
- **At-most-once retries.** A client registers a session, tags each write with
  the session and a sequence number, and keeps one request outstanding. A retry
  of its latest write returns the original result. A write that arrives with an
  older number has no effect. The cluster keeps the 100,000 sessions used most
  recently; a write from one it dropped is refused with `410`, never applied a
  second time. `server.Client` does all of this. A plain write without a
  session, like the ones above, has no such protection if you retry it.
- **Unknown outcomes are reported as errors.** A failed or timed-out write may
  or may not have taken effect. `server.Client.Do` retries until its context
  expires, but calling `Do` again is a new operation, not a retry.
- **Durability.** A write is acknowledged only after a majority of nodes
  have fsynced it. What is tested is that acknowledged writes survive process
  crashes of any minority. Surviving machine power loss also depends on
  directory entries being durable. Outside Windows the code fsyncs the data
  directory after creating the log and after renaming a new snapshot into
  place. Go cannot fsync a directory on Windows. Power loss was not tested.
- **Damaged disks are reported.** A node whose log lost data that was already
  durable refuses to start, instead of coming back without entries it had
  acknowledged.
- **Availability.** The cluster makes progress while a majority of its members
  are up and can reach each other. Without a majority it rejects or times out
  requests; it does not acknowledge them.

## Design

**Raft node.** `raft.Node` is a deterministic state machine: the caller
feeds it ticks, messages and proposals, then calls `Ready`, which fsyncs
storage and returns outgoing messages and newly committed entries. Nothing
leaves the node before its state is durable. The implementation follows
Figure 2 of the paper, plus these parts of the paper, of Ongaro's dissertation
and small additions:

- A new leader appends an entry of its own so it can commit entries from
  earlier terms (section 5.4.2, section 8).
- Candidates resend RequestVote to peers that have not voted, because the
  paper retries RPCs that get no response (section 5.1).
- A follower that rejects AppendEntries tells the leader where its
  conflicting term starts, so the leader backs up a term at a time
  (section 5.3).
- The leader pipelines AppendEntries: it advances `nextIndex` when it sends,
  not when the follower replies, and moves it back on a rejection.
- Check-quorum (not in the paper): a leader that has not heard from a
  majority for an election timeout steps down, so clients of a partitioned
  leader are redirected instead of waiting.
- Pre-vote (dissertation, section 9.6): before raising its term, a node asks
  the others whether they would vote for it, and a node that has heard from a
  leader within an election timeout refuses. A node that cannot hear a healthy
  leader, or that was removed and does not know it, therefore cannot depose it.

**Reads** (dissertation, section 6.4). The leader sends one round of messages
and answers once a majority has replied to that round, which proves that no
newer leader existed when the read arrived. It also waits until it has applied
everything committed by then. All reads that arrive together share a round. It
does not use a lease, which would skip the round but trust clocks.

**Membership** (dissertation, chapter 4). The set of voters is an entry in the
log, and each node uses the latest one it holds. Servers are added and removed
one at a time:

- A new server first receives the whole log without counting toward any
  majority. If it stops making progress, the change is dropped.
- The leader refuses a change while another is pending. A change that arrives
  before the leader has committed an entry in its own term waits for that, a few
  milliseconds. Without the second rule, two leaders could each commit a
  different change (a flaw found in the first published version).
- It refuses to remove a server if those left would have no reachable majority.
- A removed ID can never return. A server that comes back with an empty disk
  under its old ID has forgotten its votes and entries.
- Replies from the leader list the current servers, so a client keeps up even if
  every server it started with has been replaced.

**Cluster name.** Every message carries the name given with `-cluster`, and a
node ignores, logs and counts messages with another one. Node IDs repeat from
one cluster to the next, so without a name a reused address or a wrong `-peers`
entry could make a leader count a copy on another cluster's server as one of its
own. A leader also ignores a follower that claims to hold an entry it never sent.

**Storage.** Term, vote and log entries go to an append-only write-ahead log.
Each record is `[length][CRC32C][type][payload]`, and each batch starts with a
marker that holds its own position. A batch is written only after the one
before it was fsynced, so a marker proves that everything in front of it was
durable. On recovery, a bad record in the last batch is a write torn by a crash
and is cut off; a bad record with a marker after it is corruption, and the node
stops. A snapshot is written to its own file (temp file, fsync, rename), then
the log is rewritten to hold only the entries after it. If a crash happens
between those two steps, recovery keeps the old log's entries only if the log
contains the snapshot's last entry with the same term, which is the rule
InstallSnapshot uses.

**Replica and server.** `kv.Replica` proposes each write and completes it when
its entry is applied. If the applied entry has a different term, or the node
stops being leader, it tells the client to retry. Every 10,000 entries
(configurable) it compacts the log into a JSON snapshot of the data and the
sessions. The server runs everything on one goroutine. Each loop iteration
handles up to `-max-batch` queued requests and Raft messages, then performs one
fsync and one send per peer. Nodes exchange gob-encoded messages over TCP, one
connection per peer. A sender drops a connection as soon as the peer closes it
and, on Linux, after one second without an acknowledgment, then looks the
peer's address up again.

## Testing

```
go test ./...          # about 20 seconds; with -race, about 3 minutes
go test ./... -short   # a few seconds
go test ./sim -v       # prints the counts below
```

**Simulation** (`sim/`). A single-threaded event loop runs a whole cluster
in virtual time. Every delay, drop, partition, crash and membership change
comes from one seed, so a failing seed replays exactly. While a fault schedule
runs, the simulator:

- drops 5% of messages, duplicates 2%, delays them 1 to 10ms with an
  occasional extra delay of up to 100ms (which reorders them);
- every 50 to 300ms, heals the network, splits nodes into random groups,
  isolates the leader, crashes a node, crashes a node during its next fsync, or
  crashes and restarts a node within 30ms;
- crashes a node right after it handles a message with probability 0.2%;
- in a third of the runs, has two operators add and remove servers at the same
  time, through whichever node says it leads. Half of the removed servers are
  left running, without being told;
- in a third of the runs, keeps fewer sessions than there are clients, so
  sessions expire all the time.

The simulated disk keeps synced bytes and, on a crash, a random prefix of
unsynced ones, half the time with a stretch of zeros in it. It treats snapshot
writes and renames as atomic and durable.

After every event it checks Election Safety and Leader Completeness, and on
every apply it checks State Machine Safety. It checks Log Matching every
100ms and checks that snapshots taken at the same index are identical.
After the faults stop, the cluster must make progress again.

| Test | What runs | Result |
|---|---|---|
| Raft safety | 900 runs of 10 seconds: 150 seeds in each of 6 setups (3 or 5 nodes, compaction, membership changes); 163,373 proposals; 12,403 crashes, 1,438 of them during an fsync; 11,288 partitions; 5,942 leader changes; 2,814 servers added and 2,360 removed | 0 violations |
| Linearizability | 750 histories: 125 seeds in each of 6 setups; 407,074 operations: 401,503 acknowledged, 5,571 with an unknown outcome; 224,974 reads, 121,270 puts, 60,830 CAS; 7,341 crashes, 854 of them during an fsync; 5,185 partitions; 4,223 leader changes; 1,798 servers added and 1,350 removed; 9,879 sessions expired; 1,930 snapshots sent | 0 violations |

A passing run means no violation was found in these schedules; it is not a
proof.

Porcupine checks each key's history against a sequential model of a register
with CAS. Timed-out operations stay in the history with an unknown result and
may take effect at any time after their call. Porcupine sees operations, not
sessions, so a timed-out write that takes effect after its client's later
request would still look linearizable to it. The state machine itself prevents
that case, and `TestMachineIgnoresStaleSequence` checks it.

**Checking the checks.** To confirm that the tests detect real bugs, I injected
one bug at a time and reran them. All 31 were caught, 15 of them by the
simulator:

| Injected bug | Caught by |
|---|---|
| Answer reads without confirming leadership | Porcupine, unit test |
| Read at the commit index a new leader happens to know | Porcupine, unit test |
| Answer a read before its index is applied | Porcupine |
| Allow two membership changes at once | Simulator (Leader Completeness), unit test |
| Allow a membership change before the leader commits in its term | Simulator (Leader Completeness), unit test |
| Leave the membership out of snapshots | Simulator (no progress), unit test |
| Let a removed server win pre-votes while a leader is alive | Simulator (no progress), unit test |
| Accept a write from an expired session | Porcupine, unit test |
| Apply a retried write again | Porcupine, unit test |
| Grant votes and pre-votes without the up-to-date-log check | Simulator (Leader Completeness), unit test |
| Do not fsync the log | Simulator (Leader Completeness) |
| Do not persist the vote | Simulator (two leaders in a term), unit test |
| Do not restore the snapshot into the state machine | Simulator (snapshots at the same index differ) |
| Never send InstallSnapshot | Simulator (panic), unit test |
| Start elections without a pre-vote | Simulator (no progress), unit test |
| Commit an earlier-term entry by counting replicas (Figure 8) | Unit test only |
| Take a new leader's unconfirmed membership for a pending change, or refuse a change because of it | Unit tests only |
| Count a copy that the leader never sent, or accept messages from another cluster | Unit tests only |
| Count a removed leader's own copy, or a joining server's | Unit tests only |
| Keep a membership whose log entry was replaced | Unit test only |
| Let a removed ID return | Unit test only |
| Treat corruption as a torn write | Unit test only |
| Grant votes, but not pre-votes, without the up-to-date-log check | Unit test only |
| Grant a pre-vote while a leader is alive, or answer a stale one with nothing | Unit tests only |
| Reply to the client without checking the applied entry's term | Unit test only |
| Keep a conflicting log suffix on InstallSnapshot or during recovery | Unit tests only |

Three of these found gaps in the tests first. The simulator missed the first bug
until it had a client that only reads, and writers that give up on a cut-off
leader sooner than it steps down. The bugs that only unit tests catch sit on
paths that random schedules rarely reach, or need two rare events at once.

**What the simulator could not find.** It runs one cluster at a time. Repeating
the server tests, several processes at once, crashed a node once in more than
200 runs. The new leader had one entry in its log, and a message said that
node 2 held entry 150. Only a node of another test cluster, reached through a
reused port, could have sent that. The same message in a unit test reproduced
the crash and showed that the leader counted the copy. Cluster names and the
check on follower claims came from this, and each now has a test.

**Unit tests** also cover recovery with every byte of the last batch cut off or
flipped (the node recovers), every earlier byte flipped (the node refuses to
start), a crash between writing a snapshot and rewriting the log, and a one-way
partition, which must not change the leader or the term.

**Server tests** (`server/`, `cmd/qkv/`) run nodes in-process over TCP and
HTTP. One replaces all three servers of a cluster while a client that was told
about a single node keeps writing. Others cover mutual TLS, where a forged
high-term message from a sender without a peer certificate must not depose the
leader; messages from another cluster; the 1 MiB request limit; a write in
flight during shutdown; and the fault-injection endpoint being off by default.

**Container tests.** `scripts/smoke.sh` stops the leader of a Compose cluster
and replaces it with a new server. `scripts/k8s-smoke.sh` deletes the leader's
pod in Kubernetes, then grows the cluster to four pods. Both check that an
acknowledged write survives. The Kubernetes test found two problems that every
test on one machine had missed, because there a killed process always resets
its connections:

1. When a pod was replaced, its peers kept writing into the connection to its
   old address, where nothing answers, so the new pod never heard from the
   leader. It kept starting elections: 174 terms in 35 seconds, with no end.
   Dropping unanswered connections brought that to about 40 terms in 4.5
   seconds, the time peers took to learn the new address.
2. Those elections were needless, because the other two nodes had a working
   leader. With pre-vote, replacing the leader's pod costs one election.

CI runs all of this, plus gofmt, vet, staticcheck, `govulncheck` and the race
detector, on every pull request.

## Running a cluster

In Kubernetes, `deploy/k8s/quorum-kv.yaml` holds a StatefulSet with stable
addresses and volumes, a disruption budget that lets one node go at a time, a
network policy that admits only members to the Raft port, and probes. It
expects an image named `quorum-kv` that the cluster can pull. To grow it:

```
kubectl scale statefulset/qkv --replicas=4
kubectl exec qkv-1 -- /qkv member add 4 qkv-4.qkv-peers:7000   # on the pod that leads
```

As plain processes:

```
go build -o qkv ./cmd/qkv
./qkv node -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -http 127.0.0.1:8001 -admin 127.0.0.1:9101 -dir data/1
./qkv node -id 2 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -http 127.0.0.1:8002 -admin 127.0.0.1:9102 -dir data/2
./qkv node -id 3 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -http 127.0.0.1:8003 -admin 127.0.0.1:9103 -dir data/3
./qkv member -admin http://127.0.0.1:9101 list
```

`-peers` lists the first members and is read only until the data directory
holds a membership. A node that is not in it waits until it is added.

To make retries safe without `server.Client`, register a session once and
number its writes:

```
curl -X POST localhost:8001/kv -d '{"kind":"register"}'            # {"ok":true,"client":42}
curl -X POST localhost:8001/kv -d '{"kind":"cas","key":"city","expect":"Houston","value":"Austin","client":42,"seq":1}'
```

| Flag | Effect |
|---|---|
| `-cluster` | The cluster's name, `default` unless set. Give each cluster its own. The Kubernetes manifest uses the namespace. |
| `-ops` | Serves `/metrics`, `/healthz` and `/readyz` on a separate address. Liveness fails when the server loop has been stuck for 10 seconds, for example on a disk; readiness fails while the node knows no leader or is stopping. |
| `-admin` | Serves `/members` for `qkv member`. Off by default. It has no authentication, so keep it on loopback and go through `docker compose exec` or `kubectl exec`. |
| `-raft-addr`, `-raft-listen` | The address peers dial, for a node that joins later, and the address to listen on, when it differs. |
| `-client-url` | Where clients reach this node, for leader hints and server lists. |
| `-peer-cert`, `-peer-key`, `-peer-ca` | Mutual TLS between nodes. Both sides need a certificate from that CA. |
| `-tls-cert`, `-tls-key`, `-tls-client-ca` | TLS for clients, and client certificates if a CA is given. |
| `-fault-injection` | Adds `/admin/partition` for tests. Off by default, because anyone who can reach it can stop the cluster. |

On `SIGTERM` a node stops accepting connections, finishes the requests it has
(for up to 5 seconds) and exits with status 0. Logs are JSON.

**When something breaks:**

| Symptom | What to do |
|---|---|
| Alert `NoLeader` | No majority can talk to each other. Bring nodes back; nothing else can restore writes. |
| Alert `NodeDown` | Restart it with its data directory. If the disk is gone, remove the member and add a new server under a new ID. Never start an empty disk under an old ID. |
| A node exits with `log is corrupt` | Its disk lost acknowledged data. Remove the member and add a new server under a new ID. |
| Alert `SlowFsync` | The disk is too slow. Past 150ms, fsyncs cause elections. |
| `another membership change is in progress` | Wait for it. `qkv member list` shows the server that is joining. |

## Measurements

`qkv bench` and `qkv faults` start a cluster of real `qkv node` processes,
each with its own data directory, and drive it over HTTP. `qkv faults` exits
with an error if a partition cannot be applied, if any write is acknowledged
while no group holds a majority, or if any acknowledged write is missing
after healing.

Conditions: one laptop (Intel Core Ultra 7 165H, 22 logical CPUs, 32 GB RAM,
1 TB NVMe SSD, Windows 11 Enterprise, Go 1.27.4). Nodes and clients share
the machine and talk over loopback. Every node fsyncs (`FlushFileBuffers`)
before acknowledging. A 200-byte append plus fsync on this disk takes about
0.7ms at p50 and 12ms at p99. The machine was also running other workloads
(CPU load sampled at 26 to 69% between runs), so numbers vary between runs.
Each throughput figure is the median of 3 interleaved runs, with the range in
brackets.

**Write throughput and latency.** 64 clients, each with one outstanding
100-byte put to random keys, 10 seconds after a 1-second warm-up.

| Nodes | Server loop | Writes/s | p50 latency | p99 latency |
|---|---|---|---|---|
| 3 | one request per fsync (`-max-batch 1`) | 1,012 [904 to 1,048] | 55.7ms | 267ms |
| 3 | batched (`-max-batch 256`) | 7,882 [7,688 to 8,533] | 6.4ms | 27.5ms |
| 5 | one request per fsync | 945 [924 to 1,052] | 62.5ms | 169ms |
| 5 | batched | 6,329 [5,781 to 7,605] | 7.9ms | 40.3ms |

Batching raised write throughput 7.8x on 3 nodes and 6.7x on 5 nodes, and
cut median latency 8 to 9x. Latencies are medians across the three runs. Both modes pipeline AppendEntries; batching
adds group commit (one fsync per batch on the leader and on each follower)
and one AppendEntries per follower per batch.

**Faults** (`qkv faults`, 16 writer clients, batched, each write to a new
key with a 2-second deadline):

| Scenario | 5 nodes | 3 nodes |
|---|---|---|
| Leader and a minority of nodes cut off for 6s | 2 of 5 cut off (40%), leader included: 0 writes failed; longest pause in acknowledged writes 480ms, then the majority continued | 1 of 3 cut off (the leader): 0 writes failed; longest pause 210ms |
| No group holds a majority, for 5s | 0 of 48 writes acknowledged; all rejected or timed out | 0 of 48 acknowledged |
| After healing, read back every write | 0 of 35,535 acknowledged writes missing | 0 of 30,809 missing |
| Kill the leader process without shutdown (TerminateProcess), 20 times, restarting it after each kill | Time to the next acknowledged write: p50 207ms, p95 387ms, max 1.0s | p50 255ms, p95 583ms, max 1.2s |

The election timeout is randomized between 150 and 300ms, which dominates
failover time.

Reproduce with:

```
go build -o qkv ./cmd/qkv
./qkv bench -nodes 3 -clients 64 -duration 10s -max-batch 1
./qkv bench -nodes 3 -clients 64 -duration 10s -max-batch 256
./qkv faults -nodes 5 -trials 20
```

**Later changes.** The figures above come from the first version, which sent
reads through the log. The current version was compared with the one before it
on a 4-core Linux VM with 3 nodes and 64 clients: five runs of 8 seconds each,
alternating between the two, median and range.

| Requests | Before | Now | p50 before | p50 now |
|---|---|---|---|---|
| All reads | 17,858/s (17,452 to 18,566) | 26,073/s (24,236 to 27,868) | 3.2ms | 2.0ms |
| 90% reads | 17,689/s (17,534 to 18,897) | 20,406/s (20,178 to 21,991) | 3.3ms | 2.8ms |
| All writes | 17,159/s (16,417 to 17,424) | 16,351/s (15,762 to 17,800) | 3.4ms | 3.6ms |

Reads no longer wait for an fsync; writes did not change measurably. An fsync
takes only 0.09ms on that VM, so CPU is the limit there. A read saves more on a
slower disk, but that was not measured.

The fault run on the same VM, with 16 clients writing:

| Scenario | 5 nodes | 3 nodes |
|---|---|---|
| Kill the leader, 20 times: time to the next acknowledged write | p50 169ms, p95 244ms, max 255ms | p50 193ms, p95 264ms, max 267ms |
| Replace a dead server while clients write | 169ms, 0 of 33,051 writes failed | 236ms, 0 of 39,944 writes failed |
| Read back every write acknowledged around the partitions and the replacement | 0 of 123,684 missing | 0 of 149,988 missing |

Writes from the leader kills are timed but not read back here; the simulator
checks that a leader crash loses nothing.

## Limits

- **One change at a time.** Membership changes add or remove one server; there
  is no joint consensus. Nothing replaces a failed server automatically.
- **Whole-state snapshots.** The state machine lives in memory. A snapshot
  is a JSON copy of the whole state, sent in one message rather than in
  chunks, so this suits small data sets.
- **Damage to the last batch looks like a torn write.** If the disk corrupts
  the most recent batch after it was synced, recovery cannot tell that from a
  crash.
- **A disk swapped under an old ID is not detected.** The node would join as if
  it had never voted. Remove it and use a new ID instead.
- **No power-loss testing.** Every crash tested was a process crash.
  Go cannot fsync a directory on Windows, so there a newly created log or a
  renamed snapshot may not survive a power failure until NTFS flushes its
  metadata. Other systems fsync the directory. The simulated disk treats
  renames as durable.
- **Two clusters with the same name can still mix.** The name guards against
  accidents. Only certificates from a CA of its own keep a cluster closed.
- **Simulated partitions in `qkv faults`** are injected by the node's
  transport, not by the operating system.
- **Single-machine measurements.** Benchmarks ran over loopback on one
  machine, so they include no real network latency.
- **TLS is optional, and there is no per-client authorization.** Without the
  certificate flags, traffic is plaintext and unauthenticated. Any client
  that can connect can read and write every key. Certificates are read once,
  so rotating them needs a restart.
- **Dead connections off Linux.** Other systems have no equivalent of the
  one-second limit here, so a peer whose machine vanished is noticed only
  when the operating system gives up on the connection.
- **No upgrade path from the first version.** The log and snapshot formats
  changed, and a node refuses to open the old ones.
- **Never run in production.** No one depends on it. Use etcd for that.
