# quorum-kv

A replicated key-value store built on a Raft implementation written from the
extended Raft paper (Ongaro and Ousterhout, "In Search of an Understandable
Consensus Algorithm"). It is written in Go using only the standard library;
the tests also use [Porcupine](https://github.com/anishathalye/porcupine) to
check linearizability.

- `raft/`: leader election, log replication, commit, persistence, snapshots
  and InstallSnapshot.
- `kv/`: the state machine (Get, Put, compare-and-set) with client sessions,
  and the replica that connects it to a Raft node.
- `sim/`: a deterministic, seeded simulator that runs whole clusters through
  network and disk faults and checks Raft's safety properties and
  linearizability.
- `server/`, `cmd/qkv/`: a node process (Raft over TCP, clients over HTTP),
  a client, and tools that run a local multi-process cluster to measure
  throughput, partitions and failover.

## What it guarantees

Fault model: node processes crash and restart (crash-recovery); the network
may drop, delay, reorder and duplicate messages and partition nodes; a crash
may tear the last write to the log. Nodes are not malicious. Machine power
loss is outside the tested model (see Durability below).

Under that model:

- **Linearizable operations.** Get, Put and CAS take effect atomically at
  some point between request and response. Reads go through the log like
  writes.
- **At-most-once retries.** Each client tags requests with a session ID and
  sequence number and keeps one request outstanding. Only a retry of the
  client's latest request returns that request's original result. A request
  that arrives with an older sequence number, for example a timed-out
  request still in flight, has no effect; the reply carries the latest
  request's result and the client must ignore it. A failed or timed-out
  request has an unknown outcome. `server.Client.Do` retries internally with
  the same sequence number until its context expires, but every call to
  `Do` takes a new sequence number, so calling `Do` again after a timeout is
  a new operation, not a retry.
- **Durability.** A write is acknowledged only after a majority of nodes
  have fsynced it to their logs. What is tested is that acknowledged writes
  survive process crashes of any minority, including crashes that tear the
  last write. Surviving machine power loss also depends on directory
  entries being durable. Outside Windows the code fsyncs the data
  directory after creating the log and after renaming a new snapshot into
  place. Go cannot fsync a directory on Windows, so there a power failure
  soon after either step could undo it. Power loss was not tested.
- **Availability.** The cluster makes progress while a majority of nodes are
  up and can reach each other. Without a majority it rejects or times out
  requests; it does not acknowledge them.

## Design

**Raft node.** `raft.Node` is a deterministic state machine: the caller
feeds it ticks, messages and proposals, then calls `Ready`, which fsyncs
storage and returns outgoing messages and newly committed entries. Nothing
leaves the node before its state is durable. The implementation follows
Figure 2 of the paper, plus these parts of the paper and small additions:

- A new leader appends a no-op entry so it can commit entries from earlier
  terms (section 5.4.2, section 8).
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

**Storage.** Term, vote and log entries go to an append-only write-ahead
log. Each record is `[length][CRC32C][type][payload]`. On recovery, the first
record that is incomplete or fails its checksum is treated as a torn write:
it and everything after it are discarded and the file is truncated. A
snapshot is written to its own file (write temp file, fsync, rename), then
the log is rewritten to hold only the entries after it. If a crash happens
between those two steps, recovery keeps the old log's entries after the
snapshot only if the log contains the snapshot's last entry with the same
term, which is the rule InstallSnapshot uses.

**Replica and server.** `kv.Replica` proposes each request and completes it
when its entry is applied. If the applied entry has a different term, or the
node stops being leader, it tells the client to retry. Every 10,000 entries
(configurable) it compacts the log into a JSON snapshot of the data and
session table. The server runs everything on one goroutine. Each loop
iteration handles up to `-max-batch` queued client requests and Raft
messages, then performs one fsync and one send per peer. With
`-max-batch 1`, each request gets its own fsync and its own AppendEntries.
Nodes exchange gob-encoded messages over TCP, one connection per peer.

## Testing

```
go test ./...          # about 1 minute
go test ./... -short   # a few seconds
go test ./sim -v       # prints the counts below
```

**Unit tests** (`raft/`, `kv/`) cover specific scenarios from the paper:
the Figure 8 commit rule, the election restriction, a vote surviving a
restart, a delayed AppendEntries that must not truncate, conflict
replacement surviving a restart, rejection hints, InstallSnapshot discarding
or keeping the log, a leader sending a snapshot to a lagging follower,
recovery from a torn write at every byte offset of the last record, a crash
between writing a snapshot and rewriting the log, at-most-once retries and
CAS, and a deposed leader whose pending entry is replaced and committed in
one message.

**Simulation** (`sim/`). A single-threaded event loop runs a whole cluster
in virtual time. Every delay, drop, partition and crash comes from one seed,
so a failing seed replays exactly. While a fault schedule runs, the
simulator:

- drops 5% of messages, duplicates 2%, delays them 1 to 10ms with an
  occasional extra delay of up to 100ms (which reorders them);
- every 50 to 300ms, heals the network, splits nodes into random groups,
  isolates the leader, crashes a node, crashes a node during its next fsync
  (keeping a random prefix of the unsynced bytes, which can tear a record),
  or crashes and restarts a node within 30ms;
- crashes a node right after it handles a message with probability 0.2%,
  then restarts it within 5ms.

The simulated disk keeps synced bytes and, on a crash, a random prefix of
unsynced ones. It treats snapshot writes and renames as atomic and durable.

After every event it checks Election Safety and Leader Completeness, and on
every apply it checks State Machine Safety. It checks Log Matching every
100ms and checks that snapshots taken at the same index are identical.
After the faults stop, the cluster must make progress again. Each scenario
runs on 3- and 5-node clusters, with compaction off and with a snapshot
every 25 entries.

| Test | What runs | Result |
|---|---|---|
| `TestRaftSafetyUnderFaults` | 600 runs × 10s virtual time, one client proposing every 20ms | No invariant violations. Injected: 6,838 crashes (1,445 during fsync), 7,487 partitions, 898,534 dropped messages, 3,429 elections won, 1,345 InstallSnapshots |
| `TestLinearizableUnderFaults` | 500 histories, each with 5 clients on 3 keys: 5s with faults, 2s after healing | No linearizability violations in 500 tested histories: 220,335 operations (87,903 reads, 88,226 puts, 44,206 CAS), of which 4,936 timed out and are checked as unknown outcomes. Injected: 3,862 crashes, 3,325 partitions, 3,916 InstallSnapshots |

A passing run means no violation was found in these schedules; it is not a
proof.

**Linearizability check (Porcupine).** Porcupine checks each key's history
against a sequential model of a register with CAS. Timed-out operations
stay in the history with an unknown result and may take effect at any time
after their call. Porcupine sees operations, not session IDs or sequence
numbers, so a timed-out write that takes effect after its client's later
request would still look linearizable to it.

**Session check.** The state machine itself prevents that case: it ignores
any request whose sequence number is not newer than the last one it applied
for that session. `TestMachineIgnoresStaleSequence` applies a client's
request after its next one and checks that it has no effect, and
`TestMachineAppliesRetryOnce` checks that a retry is applied once.

**Checking the checks.** To confirm the harness detects real bugs, I
injected one bug at a time and reran the tests:

| Injected bug | Caught by |
|---|---|
| Grant votes without the up-to-date-log check | Simulator (Leader Completeness) |
| Do not fsync the log | Simulator (Leader Completeness) |
| Do not persist the vote | Simulator (two leaders in one term) |
| Disable client sessions | Porcupine |
| Do not restore the snapshot into the state machine | Simulator (snapshots at the same index differ) |
| Never send InstallSnapshot | Simulator (the leader panics reading compacted entries) |
| Reply to the client without checking the applied entry's term | Unit test only |
| Commit an earlier-term entry by counting replicas (Figure 8) | Unit test only |
| Keep a conflicting log suffix on InstallSnapshot or during recovery | Unit tests only |

At first the simulator missed the lost-vote bug: candidates sent RequestVote
once per term, so a voter that crashed and restarted never received the
second candidate's request. Retrying vote requests, as the paper does for any
RPC without a response, closed that gap; it also means a lost vote request no
longer costs a whole election timeout.

The bugs marked "unit test only" sit on paths the simulator rarely or never
reaches:

- **Missing term check on replies.** Porcupine caught this bug until deposed
  leaders began failing their pending requests immediately. Now the bug needs
  a single AppendEntries that both replaces and commits the deposed leader's
  entry, which a unit test constructs directly.
- **Figure 8.** This bug cannot occur through real messages here. Every
  acknowledgment a new leader receives covers its own no-op entry, so the
  current-term check never decides the outcome. A unit test pins the rule
  anyway.
- **Conflicting suffix.** The next AppendEntries overwrites a kept
  conflicting suffix before it can commit.

**Network integration test** (`server/`) runs three nodes in-process over
TCP and HTTP and exercises Put, Get and CAS.

## Running a cluster

```
go build -o qkv ./cmd/qkv
./qkv node -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -http 127.0.0.1:8001 -dir data/1
./qkv node -id 2 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -http 127.0.0.1:8002 -dir data/2
./qkv node -id 3 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -http 127.0.0.1:8003 -dir data/3

curl -X POST localhost:8001/kv -d '{"kind":"put","key":"a","value":"1","client":7,"seq":1}'
curl -X POST localhost:8001/kv -d '{"kind":"cas","key":"a","expect":"1","value":"2","client":7,"seq":2}'
curl -X POST localhost:8001/kv -d '{"kind":"get","key":"a","client":7,"seq":3}'
curl localhost:8001/status
```

A node that is not the leader answers `503` with the leader's ID.
`server.Client` follows these hints and retries for you.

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

## Limits

- **Fixed membership.** There are no membership changes.
- **No pre-vote.** A node that rejoins after a partition with a higher term
  forces the leader to step down and causes an election.
- **Reads go through the log.** There is no ReadIndex or lease, so each read
  costs a log append and an fsync.
- **Sessions never expire.** The session table grows with the number of
  distinct clients.
- **Whole-state snapshots.** The state machine lives in memory. A snapshot
  is a JSON copy of the whole state, sent in one message rather than in
  chunks.
- **Corruption looks like a torn write.** A checksum failure in the log is
  treated as a torn tail write, so corruption of already-synced data is not
  told apart from a crash.
- **No power-loss testing.** Every crash tested was a process crash.
  Go cannot fsync a directory on Windows, so there a newly created log or a
  renamed snapshot may not survive a power failure until NTFS flushes its
  metadata. Other systems fsync the directory.
- **Simulated disk crashes** lose a suffix of unsynced bytes. They do not
  reorder or corrupt sectors, and they treat renames as durable.
- **Simulated partitions in `qkv faults`** are injected by the node's
  transport, which drops traffic to and from blocked peers through an
  unauthenticated admin endpoint, not by the operating system.
- **Single-machine measurements.** Benchmarks ran over loopback on one
  machine, so they include no real network latency.
- **No security.** There is no authentication or TLS.
- **Race detector not run.** The Go race detector needs cgo, which was not
  available on the test machine.
