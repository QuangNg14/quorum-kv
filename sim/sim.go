// Package sim runs a Raft cluster in a deterministic, single-threaded
// simulation. Virtual time, network delays, message loss, duplication,
// partitions, crashes, torn writes and membership changes all come from one
// seeded random source, so a failing seed replays exactly.
package sim

import (
	"container/heap"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"

	"github.com/QuangNg14/quorum-kv/kv"
	"github.com/QuangNg14/quorum-kv/raft"
)

const (
	tickMs         = 10
	electionTicks  = 10
	heartbeatTicks = 2
)

type Stats struct {
	Delivered, Dropped, Duplicated       int
	Crashes, CrashesDuringSync, Restarts int
	Partitions, LeaderChanges            int
	Proposed, Applied                    int
	SnapshotsSent                        int
	MembersAdded, MembersRemoved         int
	SessionsExpired                      int
}

type Options struct {
	Nodes         int    // members the cluster starts with
	SnapshotEvery uint64 // entries between log compactions; 0 means never
	MaxSessions   int
	// Churn adds and removes servers while faults are on, up to extraNodes.
	Churn bool
}

// extraNodes is how many servers Churn may add over a run.
const extraNodes = 12

type Cluster struct {
	Options
	rng   *rand.Rand
	now   int64 // virtual milliseconds
	seq   uint64
	queue eventQueue
	nodes []*node
	group []int // partition group per node; nodes talk only within a group

	// Faults enables message loss, long delays, partitions and crashes.
	Faults bool
	Stats  Stats
	// Err is the first invariant violation found.
	Err error

	leaders   map[uint64]int           // term -> leader, for Election Safety
	committed map[uint64]raft.Entry    // index -> entry applied by any node
	lastIndex uint64                   // highest index in committed
	snapshots map[uint64]raft.Snapshot // index -> snapshot at that index

	clients        []*client
	history        []Record
	clientsStopped bool
}

type node struct {
	id      int
	disk    *raft.MemDisk
	rn      *raft.Node // nil while crashed
	r       *kv.Replica
	inc     int // incarnation, so a crashed node's pending ticks are ignored
	applied uint64
	joined  bool // has been a member, if it is not one of the first
	off     bool // removed from the cluster and switched off for good
}

func New(seed uint64, o Options) *Cluster {
	c := &Cluster{
		Options:   o,
		rng:       rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		leaders:   map[uint64]int{},
		committed: map[uint64]raft.Entry{},
		snapshots: map[uint64]raft.Snapshot{},
	}
	for range o.Nodes {
		c.addNode()
	}
	for _, nd := range c.nodes {
		c.start(nd)
	}
	c.after(c.rng.Int64N(300), c.nemesis)
	c.after(100, c.checkLogsPeriodically)
	if o.Churn {
		// Two operators, so that changes also compete.
		c.after(100+c.rng.Int64N(200), c.operator)
		c.after(100+c.rng.Int64N(200), c.operator)
	}
	return c
}

func (c *Cluster) addNode() *node {
	nd := &node{id: len(c.nodes) + 1, disk: raft.NewMemDisk()}
	c.nodes = append(c.nodes, nd)
	c.group = append(c.group, 0)
	return nd
}

// spare returns a running server that never got to join, or a new one, or nil
// if there have been enough.
func (c *Cluster) spare() *node {
	for _, nd := range c.nodes[c.Nodes:] {
		if !nd.joined && nd.rn != nil {
			return nd
		}
	}
	if len(c.nodes) == c.Nodes+extraNodes {
		return nil
	}
	nd := c.addNode()
	c.start(nd)
	return nd
}

// operator adds or removes a server through whichever node says it leads,
// and schedules itself again once it has the answer or gives up.
func (c *Cluster) operator() {
	again := func() { c.after(c.rng.Int64N(200), c.operator) }
	l := c.leader()
	if !c.Faults || l == nil {
		again()
		return
	}
	answered := false
	answer := func(count *int, then func()) func(error) {
		return func(err error) {
			if err == nil {
				*count++
				then()
			}
			if !answered {
				answered = true
				again()
			}
		}
	}
	config, _ := l.rn.Members()
	// Prefer three to five members, but pass through one and two as well.
	n := len(config.Members)
	if c.rng.IntN(6) < n-1 {
		gone := c.nodes[config.Members[c.rng.IntN(n)].ID-1]
		l.r.RemoveMember(gone.id, answer(&c.Stats.MembersRemoved, func() {
			// Half of the removed servers stay on: nobody told them, and they
			// must not be able to disturb the cluster.
			if c.rng.IntN(2) == 0 {
				gone.off = true
				if gone.rn != nil {
					c.after(1, func() { c.crash(gone) })
				}
			}
		}))
	} else if nd := c.spare(); nd != nil {
		l.r.AddMember(raft.Member{ID: nd.id}, answer(&c.Stats.MembersAdded, func() { nd.joined = true }))
	} else {
		again()
		return
	}
	c.flush(l)
	c.after(1_000, func() {
		if !answered { // the leader crashed; an answer will never come
			answered = true
			again()
		}
	})
}

func (c *Cluster) Now() int64 { return c.now }

// Node returns the Raft node with the given ID, or nil if it is crashed.
func (c *Cluster) Node(id int) *raft.Node { return c.nodes[id-1].rn }

// RunFor processes events for d virtual milliseconds or until an invariant
// is violated.
func (c *Cluster) RunFor(d int64) {
	c.RunUntil(func() bool { return false }, d)
}

// RunUntil processes events until done returns true, d virtual milliseconds
// pass or an invariant is violated, and reports whether done returned true.
func (c *Cluster) RunUntil(done func() bool, d int64) bool {
	end := c.now + d
	for c.Err == nil && len(c.queue) > 0 && c.queue[0].at <= end {
		if done() {
			return true
		}
		e := heap.Pop(&c.queue).(*event)
		c.now = e.at
		e.fn()
	}
	if c.Err == nil {
		c.now = max(c.now, end)
	}
	return done()
}

// Heal stops fault injection, reconnects every node and restarts crashed ones.
func (c *Cluster) Heal() {
	c.Faults = false
	clear(c.group)
	for _, nd := range c.nodes {
		nd.disk.FailSync = false
		c.restart(nd)
	}
}

// Propose submits data at a node that believes it is the leader and returns
// the index the entry will have if it commits.
func (c *Cluster) Propose(data []byte) (uint64, bool) {
	for _, nd := range c.nodes {
		if nd.rn != nil && nd.rn.State() == raft.Leader {
			if index, _, ok := nd.rn.Propose(data); ok {
				c.Stats.Proposed++
				c.flush(nd)
				return index, true
			}
		}
	}
	return 0, false
}

// Applied reports whether every member has applied index i.
func (c *Cluster) Applied(i uint64) bool {
	l := c.leader()
	if l == nil {
		return false
	}
	config, _ := l.rn.Members()
	for _, m := range config.Members {
		if nd := c.nodes[m.ID-1]; nd.rn == nil || nd.applied < i {
			return false
		}
	}
	return true
}

func (c *Cluster) start(nd *node) {
	st, err := raft.OpenStorage(nd.disk)
	if err != nil {
		c.fail("node %d: recovery: %v", nd.id, err)
		return
	}
	var members []raft.Member
	if nd.id <= c.Nodes {
		for id := 1; id <= c.Nodes; id++ {
			members = append(members, raft.Member{ID: id})
		}
	}
	nd.rn = raft.New(raft.Config{
		ID:             nd.id,
		Members:        members,
		ElectionTicks:  electionTicks,
		HeartbeatTicks: heartbeatTicks,
		Rand:           rand.New(rand.NewPCG(c.rng.Uint64(), c.rng.Uint64())),
	}, st)
	nd.r = kv.NewReplica(nd.rn, c.SnapshotEvery, c.MaxSessions)
	nd.applied = 0
	nd.inc++
	inc := nd.inc
	var tick func()
	tick = func() {
		if nd.inc != inc {
			return
		}
		nd.rn.Tick()
		c.flush(nd)
		c.after(tickMs, tick)
	}
	c.after(1+c.rng.Int64N(tickMs), tick)
}

func (c *Cluster) crash(nd *node) {
	if nd.rn == nil {
		return
	}
	nd.rn, nd.r = nil, nil
	nd.inc++
	nd.disk.Crash(c.rng)
	c.Stats.Crashes++
}

// flush collects a node's output after it handled an input: its state is
// made durable, its messages enter the network and its committed entries are
// checked against every other node's.
func (c *Cluster) flush(nd *node) {
	rd, err := nd.r.Flush()
	if errors.Is(err, raft.ErrCrashDuringSync) {
		c.Stats.CrashesDuringSync++
		c.crash(nd)
		return
	}
	if err != nil {
		c.fail("node %d: %v", nd.id, err)
		return
	}
	for _, m := range rd.Messages {
		c.send(m)
	}
	if rd.Snapshot != nil {
		c.restore(nd, *rd.Snapshot)
	}
	for _, e := range rd.Entries {
		c.apply(nd, e)
	}
	c.checkLeader(nd)
}

func (c *Cluster) send(m raft.Message) {
	if c.Faults && c.rng.Float64() < 0.05 {
		c.Stats.Dropped++
		return
	}
	copies := 1
	if c.Faults && c.rng.Float64() < 0.02 {
		copies = 2
		c.Stats.Duplicated++
	}
	for range copies {
		delay := 1 + c.rng.Int64N(10)
		if c.Faults && c.rng.Float64() < 0.05 {
			delay += c.rng.Int64N(100)
		}
		c.after(delay, func() { c.deliver(m) })
	}
}

func (c *Cluster) deliver(m raft.Message) {
	to := c.nodes[m.To-1]
	if to.rn == nil || c.group[m.From-1] != c.group[m.To-1] {
		c.Stats.Dropped++
		return
	}
	c.Stats.Delivered++
	if m.Type == raft.MsgSnap {
		c.Stats.SnapshotsSent++
	}
	to.rn.Step(m)
	c.flush(to)
	// Crash right after handling a message, then restart quickly; this hits
	// windows such as "voted, then lost the vote on restart".
	if c.Faults && to.rn != nil && c.rng.Float64() < 0.002 {
		c.crash(to)
		c.after(1+c.rng.Int64N(5), func() { c.restart(to) })
	}
}

// nemesis injects one fault and schedules itself again.
func (c *Cluster) nemesis() {
	defer c.after(50+c.rng.Int64N(250), c.nemesis)
	if !c.Faults {
		return
	}
	nd := c.nodes[c.rng.IntN(len(c.nodes))]
	switch r := c.rng.IntN(100); {
	case r < 20:
		clear(c.group)
	case r < 40:
		for i := range c.group {
			c.group[i] = c.rng.IntN(3)
		}
		c.Stats.Partitions++
	case r < 50:
		if l := c.leader(); l != nil {
			clear(c.group)
			c.group[l.id-1] = 1
			c.Stats.Partitions++
		}
	case r < 65:
		if nd.rn != nil {
			c.crash(nd)
		}
	case r < 75:
		if nd.rn != nil {
			nd.disk.FailSync = true // crash during the node's next fsync
		}
	case r < 90:
		// Restart soon after a crash, as a supervised process would.
		if nd.rn != nil {
			c.crash(nd)
			c.after(1+c.rng.Int64N(30), func() { c.restart(nd) })
		}
	default:
		c.restart(nd)
	}
}

func (c *Cluster) restart(nd *node) {
	if nd.rn == nil && !nd.off {
		c.start(nd)
		c.Stats.Restarts++
	}
}

func (c *Cluster) leader() *node {
	for _, nd := range c.nodes {
		if nd.rn != nil && nd.rn.State() == raft.Leader {
			return nd
		}
	}
	return nil
}

// apply checks State Machine Safety: no two nodes apply different entries
// at the same index, and each node applies indexes in order.
func (c *Cluster) apply(nd *node, e raft.Entry) {
	if e.Index != nd.applied+1 {
		c.fail("node %d applied index %d after %d", nd.id, e.Index, nd.applied)
		return
	}
	nd.applied = e.Index
	if prev, ok := c.committed[e.Index]; ok {
		if !reflect.DeepEqual(prev, e) {
			c.fail("node %d applied %+v at index %d, another node applied %+v", nd.id, e, e.Index, prev)
		}
		return
	}
	c.committed[e.Index] = e
	c.lastIndex = max(c.lastIndex, e.Index)
	c.Stats.Applied++
}

// restore checks that a snapshot a node loads covers only committed entries
// and equals every other snapshot taken at the same index.
func (c *Cluster) restore(nd *node, s raft.Snapshot) {
	if e, ok := c.committed[s.Index]; ok && e.Term != s.Term {
		c.fail("node %d restored snapshot (%d, term %d) but entry %d committed in term %d", nd.id, s.Index, s.Term, s.Index, e.Term)
	}
	if s.Index > c.lastIndex {
		c.fail("node %d restored snapshot at %d beyond the last applied index %d", nd.id, s.Index, c.lastIndex)
	}
	if prev, ok := c.snapshots[s.Index]; ok && !reflect.DeepEqual(prev, s) {
		c.fail("node %d restored a snapshot at %d that differs from another node's", nd.id, s.Index)
	}
	c.snapshots[s.Index] = s
	nd.applied = s.Index
}

// checkLeader checks Election Safety (at most one leader per term) and
// Leader Completeness (a new leader holds every entry already committed).
func (c *Cluster) checkLeader(nd *node) {
	if nd.rn == nil || nd.rn.State() != raft.Leader {
		return
	}
	term := nd.rn.Term()
	if l, ok := c.leaders[term]; ok {
		if l != nd.id {
			c.fail("term %d has two leaders: %d and %d", term, l, nd.id)
		}
		return
	}
	c.leaders[term] = nd.id
	c.Stats.LeaderChanges++
	for i := nd.rn.SnapshotIndex(); i <= c.lastIndex; i++ {
		e, ok := c.committed[i]
		if !ok {
			continue
		}
		if t, ok := nd.rn.TermAt(i); !ok || t != e.Term {
			c.fail("leader %d of term %d is missing committed entry %d (term %d)", nd.id, term, i, e.Term)
			return
		}
	}
}

func (c *Cluster) checkLogsPeriodically() {
	c.CheckLogMatching()
	c.after(100, c.checkLogsPeriodically)
}

// CheckLogMatching checks the Log Matching property: if two logs hold an
// entry with the same index and term, they are identical up to that index.
func (c *Cluster) CheckLogMatching() {
	for i, a := range c.nodes {
		for _, b := range c.nodes[i+1:] {
			if a.rn == nil || b.rn == nil {
				continue
			}
			lo := max(a.rn.SnapshotIndex(), b.rn.SnapshotIndex())
			hi := min(a.rn.LastIndex(), b.rn.LastIndex())
			k := hi
			for ; k >= lo; k-- {
				ta, _ := a.rn.TermAt(k)
				tb, _ := b.rn.TermAt(k)
				if ta == tb {
					break
				}
			}
			for j := lo; j < k; j++ {
				ta, _ := a.rn.TermAt(j)
				tb, _ := b.rn.TermAt(j)
				if ta != tb {
					c.fail("logs of %d and %d match at %d but differ at %d", a.id, b.id, k, j)
					return
				}
			}
		}
	}
}

func (c *Cluster) fail(format string, args ...any) {
	if c.Err == nil {
		c.Err = fmt.Errorf("t=%dms: "+format, append([]any{c.now}, args...)...)
	}
}

func (c *Cluster) after(d int64, fn func()) {
	c.seq++
	heap.Push(&c.queue, &event{at: c.now + d, seq: c.seq, fn: fn})
}

type event struct {
	at  int64
	seq uint64
	fn  func()
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	return q[i].at < q[j].at || q[i].at == q[j].at && q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}
