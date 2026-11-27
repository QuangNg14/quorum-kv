package sim

import (
	"fmt"
	"testing"
)

// TestRaftSafetyUnderFaults runs many seeded clusters through message loss,
// duplication, reordering, partitions, crashes and torn writes while a client
// keeps proposing. Every event is checked for Election Safety, Leader
// Completeness and State Machine Safety, and logs are checked for Log
// Matching every 100ms. After the faults stop, the cluster must commit a new
// entry on every node.
func TestRaftSafetyUnderFaults(t *testing.T) {
	seeds := 300
	if testing.Short() {
		seeds = 30
	}
	var total Stats
	for _, nodes := range []int{3, 5} {
		for seed := range uint64(seeds) {
			c := New(seed, nodes)
			c.Faults = true
			proposeEvery(c, 20)
			c.RunFor(10_000)
			c.Heal()
			c.RunFor(1_000)
			if c.Err == nil && !commitsEverywhere(c, fmt.Sprintf("final-%d", seed)) {
				c.Err = fmt.Errorf("no progress after faults stopped")
			}
			if c.Err != nil {
				t.Fatalf("nodes=%d seed=%d: %v", nodes, seed, c.Err)
			}
			add(&total, c.Stats)
		}
	}
	t.Logf("%d runs of 10s virtual time: %+v", 2*seeds, total)
}

// proposeEvery proposes a unique value every ms virtual milliseconds.
func proposeEvery(c *Cluster, ms int64) {
	n := 0
	var tick func()
	tick = func() {
		n++
		c.Propose(fmt.Appendf(nil, "v%d", n))
		c.after(ms, tick)
	}
	c.after(ms, tick)
}

func commitsEverywhere(c *Cluster, value string) bool {
	for range 5 {
		var index uint64
		propose := func() bool {
			var ok bool
			index, ok = c.Propose([]byte(value))
			return ok
		}
		if !c.RunUntil(propose, 2_000) {
			return false
		}
		committed := func() bool {
			e, ok := c.committed[index]
			return ok && string(e.Data) == value && c.Applied(index)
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
	t.PowerLosses += s.PowerLosses
	t.Restarts += s.Restarts
	t.Partitions += s.Partitions
	t.LeaderChanges += s.LeaderChanges
	t.Proposed += s.Proposed
	t.Applied += s.Applied
}
