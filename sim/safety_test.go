package sim

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/QuangNg14/quorum-kv/kv"
)

// TestRaftSafetyUnderFaults runs many seeded clusters through message loss,
// duplication, reordering, partitions, crashes, torn writes and, in some,
// membership changes while a client keeps proposing. Every event is checked for Election Safety, Leader
// Completeness and State Machine Safety, and logs are checked for Log
// Matching every 100ms. After the faults stop, the cluster must commit a new
// entry on every node.
func TestRaftSafetyUnderFaults(t *testing.T) {
	seeds := 150
	if testing.Short() {
		seeds = 15
	}
	var total Stats
	for _, cfg := range configs {
		for seed := range uint64(seeds) {
			c := New(seed, cfg)
			c.Faults = true
			proposeEvery(c, 20)
			c.RunFor(10_000)
			c.Heal()
			c.RunFor(1_000)
			if c.Err == nil && !commitsEverywhere(c, putOp(0)) {
				c.Err = fmt.Errorf("no progress after faults stopped")
			}
			if c.Err != nil {
				t.Fatalf("%+v seed=%d: %v", cfg, seed, c.Err)
			}
			add(&total, c.Stats)
		}
	}
	t.Logf("%d runs of 10s virtual time: %+v", len(configs)*seeds, total)
}

// configs are the clusters each simulation test covers. Fewer sessions than
// clients makes them expire all the time.
var configs = []Options{
	{Nodes: 3, MaxSessions: 100},
	{Nodes: 5, MaxSessions: 100},
	{Nodes: 3, MaxSessions: 100, SnapshotEvery: 25},
	{Nodes: 5, MaxSessions: 3, SnapshotEvery: 25},
	{Nodes: 3, MaxSessions: 100, Churn: true},
	{Nodes: 3, MaxSessions: 3, SnapshotEvery: 25, Churn: true},
}

// putOp encodes the n-th put proposed by this test.
func putOp(n int) []byte {
	b, _ := json.Marshal(kv.Op{Kind: kv.Put, Key: "k", Value: fmt.Sprint(n)})
	return b
}

// proposeEvery proposes a unique value every ms virtual milliseconds.
func proposeEvery(c *Cluster, ms int64) {
	n := 0
	var tick func()
	tick = func() {
		n++
		c.Propose(putOp(n))
		c.after(ms, tick)
	}
	c.after(ms, tick)
}

func commitsEverywhere(c *Cluster, value []byte) bool {
	for range 5 {
		var index uint64
		propose := func() bool {
			var ok bool
			index, ok = c.Propose(value)
			return ok
		}
		if !c.RunUntil(propose, 2_000) {
			return false
		}
		committed := func() bool {
			e, ok := c.committed[index]
			return ok && string(e.Data) == string(value) && c.Applied(index)
		}
		if c.RunUntil(committed, 2_000) {
			return true
		}
	}
	return false
}

func add(t *Stats, s Stats) {
	t.Delivered += s.Delivered
	t.Dropped += s.Dropped
	t.Duplicated += s.Duplicated
	t.Crashes += s.Crashes
	t.CrashesDuringSync += s.CrashesDuringSync
	t.Restarts += s.Restarts
	t.Partitions += s.Partitions
	t.LeaderChanges += s.LeaderChanges
	t.Proposed += s.Proposed
	t.Applied += s.Applied
	t.SnapshotsSent += s.SnapshotsSent
	t.MembersAdded += s.MembersAdded
	t.MembersRemoved += s.MembersRemoved
	t.SessionsExpired += s.SessionsExpired
}
