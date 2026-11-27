// Package raft implements the Raft consensus algorithm from "In Search of an
// Understandable Consensus Algorithm (Extended Version)" by Ongaro and
// Ousterhout.
//
// A Node is a deterministic state machine that performs no I/O except through
// its Storage. The caller feeds it clock ticks, received messages and
// proposals, then calls Ready, which makes the node's state durable and
// returns the messages to send and the entries to apply. Nothing a Node
// produces may leave the process before Ready has returned it.
package raft

import (
	"fmt"
	"math/rand/v2"
	"slices"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	return [...]string{"follower", "candidate", "leader"}[s]
}

type Config struct {
	ID    int   // non-zero
	Peers []int // IDs of all members, including ID
	// A follower or candidate starts an election after a randomized
	// timeout in [ElectionTicks, 2*ElectionTicks) ticks.
	ElectionTicks  int
	HeartbeatTicks int
	Rand           *rand.Rand
}

// maxEntriesPerMsg bounds AppendEntries size when a follower is far behind.
const maxEntriesPerMsg = 512

// Ready is the output of a Node since the previous call to Ready.
type Ready struct {
	Messages []Message
	// Snapshot, if set, replaces the state machine before Entries are applied.
	Snapshot *Snapshot
	Entries  []Entry // newly committed entries, to be applied in order
}

type Node struct {
	cfg Config
	st  *Storage

	state    State
	term     uint64
	votedFor int
	leader   int

	// log[0] is a sentinel holding the index and term of the last entry
	// covered by the snapshot, which is (0, 0) until the log is compacted.
	log      []Entry
	snapshot Snapshot
	restore  bool // the next Ready must return the snapshot
	commit   uint64
	applied  uint64

	elapsed   int // ticks since the election timer was reset
	timeout   int
	heartbeat int

	votes  map[int]bool   // candidate: votes granted this term
	next   map[int]uint64 // leader: next index to send to each peer
	match  map[int]uint64 // leader: highest index known replicated on each peer
	active map[int]bool   // leader: peers heard from in the current check-quorum window

	msgs []Message
}

// New creates a node from the state recovered by st.
func New(cfg Config, st *Storage) *Node {
	hs, snap, entries := st.State()
	n := &Node{cfg: cfg, st: st, term: hs.Term, votedFor: hs.Vote, snapshot: snap}
	n.log = append([]Entry{{Index: snap.Index, Term: snap.Term}}, entries...)
	n.commit, n.applied, n.restore = snap.Index, snap.Index, snap.Index > 0
	n.becomeFollower(n.term, 0)
	return n
}

func (n *Node) ID() int           { return n.cfg.ID }
func (n *Node) Term() uint64      { return n.term }
func (n *Node) State() State      { return n.state }
func (n *Node) Leader() int       { return n.leader }
func (n *Node) Commit() uint64    { return n.commit }
func (n *Node) LastIndex() uint64 { return n.lastIndex() }

// SnapshotIndex returns the index of the last entry covered by the snapshot.
func (n *Node) SnapshotIndex() uint64 { return n.firstIndex() }

// TermAt returns the term of the entry at index i, or false if i is before
// the start of the log or after its end.
func (n *Node) TermAt(i uint64) (uint64, bool) {
	if i < n.firstIndex() || i > n.lastIndex() {
		return 0, false
	}
	return n.termAt(i), true
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	n.elapsed++
	if n.state != Leader {
		if n.elapsed >= n.timeout {
			n.campaign()
			return
		}
		// RPCs are retried when no response arrives (§5.1), so a lost vote
		// request does not cost a whole election timeout.
		if n.state == Candidate {
			n.heartbeat++
			if n.heartbeat >= n.cfg.HeartbeatTicks {
				n.heartbeat = 0
				n.requestVotes()
			}
		}
		return
	}
	n.heartbeat++
	if n.heartbeat >= n.cfg.HeartbeatTicks {
		n.heartbeat = 0
		for _, p := range n.peers() {
			n.sendAppend(p)
		}
	}
	// A leader that has not heard from a majority for an election timeout
	// steps down, so its clients find out that it can no longer commit.
	if n.elapsed >= n.cfg.ElectionTicks {
		n.elapsed = 0
		if len(n.active) < n.quorum() {
			n.becomeFollower(n.term, 0)
			return
		}
		n.active = map[int]bool{n.cfg.ID: true}
	}
}

// Propose appends data to the log if this node is the leader and returns
// the index and term the entry will have if it commits.
func (n *Node) Propose(data []byte) (index, term uint64, ok bool) {
	if n.state != Leader {
		return 0, 0, false
	}
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Data: data}
	n.append(e)
	n.match[n.cfg.ID] = e.Index
	n.maybeCommit()
	return e.Index, e.Term, true
}

// Step processes a message received from a peer.
func (n *Node) Step(m Message) {
	if m.Term > n.term {
		leader := 0
		if m.Type == MsgApp || m.Type == MsgSnap {
			leader = m.From
		}
		n.becomeFollower(m.Term, leader)
	}
	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgApp:
		n.handleAppend(m)
	case MsgAppResp:
		n.handleAppendResp(m)
	case MsgSnap:
		n.handleSnapshot(m)
	}
}

// Compact replaces the log up to and including index, which must already be
// applied, with data, a snapshot of the state machine at that index.
func (n *Node) Compact(index uint64, data []byte) {
	if index <= n.firstIndex() {
		return
	}
	if index > n.applied {
		panic(fmt.Sprintf("raft: compacting to %d beyond applied index %d", index, n.applied))
	}
	n.snapshot = Snapshot{Index: index, Term: n.termAt(index), Data: data}
	n.log = append([]Entry{{Index: index, Term: n.snapshot.Term}}, n.log[index-n.firstIndex()+1:]...)
	n.st.SaveSnapshot(n.snapshot, n.hardState(), n.log[1:])
}

// Ready syncs storage, then returns pending messages and newly committed
// entries. If it returns an error the node's durable state is unknown and
// the node must not be used again.
func (n *Node) Ready() (Ready, error) {
	if n.state == Leader {
		for _, p := range n.peers() {
			if n.next[p] <= n.lastIndex() {
				n.sendAppend(p)
			}
		}
	}
	if err := n.st.Sync(); err != nil {
		return Ready{}, err
	}
	rd := Ready{Messages: n.msgs}
	n.msgs = nil
	if n.restore {
		s := n.snapshot
		rd.Snapshot = &s
		n.applied = s.Index
		n.restore = false
	}
	if n.commit > n.applied {
		rd.Entries = slices.Clone(n.log[n.applied+1-n.firstIndex() : n.commit+1-n.firstIndex()])
		n.applied = n.commit
	}
	return rd, nil
}

func (n *Node) campaign() {
	n.state = Candidate
	n.term++
	n.votedFor = n.cfg.ID
	n.leader = 0
	n.st.SetHardState(n.hardState())
	n.resetElectionTimer()
	n.heartbeat = 0
	n.votes = map[int]bool{n.cfg.ID: true}
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
		return
	}
	n.requestVotes()
}

func (n *Node) requestVotes() {
	for _, p := range n.peers() {
		if !n.votes[p] {
			n.send(Message{Type: MsgVote, To: p, LastIndex: n.lastIndex(), LastTerm: n.lastTerm()})
		}
	}
}

func (n *Node) becomeFollower(term uint64, leader int) {
	if term > n.term {
		n.term = term
		n.votedFor = 0
		n.st.SetHardState(n.hardState())
	}
	n.state = Follower
	n.leader = leader
	n.resetElectionTimer()
}

func (n *Node) becomeLeader() {
	n.state = Leader
	n.leader = n.cfg.ID
	n.heartbeat = 0
	n.elapsed = 0
	n.active = map[int]bool{n.cfg.ID: true}
	n.next = map[int]uint64{}
	n.match = map[int]uint64{}
	for _, p := range n.cfg.Peers {
		n.next[p] = n.lastIndex() + 1
	}
	// A leader may only count replicas for entries of its own term (§5.4.2),
	// so it appends a no-op to commit whatever earlier entries it holds.
	n.Propose(nil)
}

func (n *Node) handleVote(m Message) {
	upToDate := m.LastTerm > n.lastTerm() || m.LastTerm == n.lastTerm() && m.LastIndex >= n.lastIndex()
	grant := m.Term == n.term && (n.votedFor == 0 || n.votedFor == m.From) && upToDate
	if grant && n.votedFor != m.From {
		n.votedFor = m.From
		n.st.SetHardState(n.hardState())
	}
	if grant {
		n.resetElectionTimer()
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Success: grant})
}

func (n *Node) handleVoteResp(m Message) {
	if n.state != Candidate || m.Term != n.term || !m.Success {
		return
	}
	n.votes[m.From] = true
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
	}
}

func (n *Node) handleAppend(m Message) {
	if m.Term < n.term {
		n.send(Message{Type: MsgAppResp, To: m.From})
		return
	}
	n.becomeFollower(m.Term, m.From)

	prev, prevTerm, entries := m.PrevIndex, m.PrevTerm, m.Entries
	if prev < n.firstIndex() {
		// Entries up to firstIndex are committed, so they match the leader's.
		skip := min(n.firstIndex()-prev, uint64(len(entries)))
		entries = entries[skip:]
		prev, prevTerm = n.firstIndex(), n.log[0].Term
	}
	if prev > n.lastIndex() {
		n.send(Message{Type: MsgAppResp, To: m.From, Match: n.lastIndex() + 1})
		return
	}
	if t := n.termAt(prev); t != prevTerm {
		// Ask the leader to back up past every entry of the conflicting term.
		hint := prev
		for hint > n.firstIndex()+1 && n.termAt(hint-1) == t {
			hint--
		}
		n.send(Message{Type: MsgAppResp, To: m.From, Match: hint})
		return
	}
	// Only truncate on a real conflict: a delayed message may carry a prefix
	// of entries this node already has, followed by entries it must keep.
	for i, e := range entries {
		if e.Index <= n.lastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			n.truncate(e.Index)
		}
		n.append(entries[i:]...)
		break
	}
	last := prev + uint64(len(entries))
	if c := min(m.Commit, last); c > n.commit {
		n.commit = c
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Match: last})
}

func (n *Node) handleSnapshot(m Message) {
	if m.Term < n.term {
		n.send(Message{Type: MsgAppResp, To: m.From})
		return
	}
	n.becomeFollower(m.Term, m.From)
	s := m.Snapshot
	// A snapshot at or below commit adds nothing; the log already matches
	// the leader's up to s.Index because those entries are committed.
	if s.Index > n.commit {
		if s.Index <= n.lastIndex() && n.termAt(s.Index) == s.Term {
			n.log = append([]Entry{{Index: s.Index, Term: s.Term}}, n.log[s.Index-n.firstIndex()+1:]...)
		} else {
			n.log = []Entry{{Index: s.Index, Term: s.Term}}
		}
		n.snapshot = s
		n.commit = s.Index
		n.restore = true
		n.st.SaveSnapshot(s, n.hardState(), n.log[1:])
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Match: s.Index})
}

func (n *Node) handleAppendResp(m Message) {
	if n.state != Leader || m.Term != n.term {
		return
	}
	n.active[m.From] = true
	if !m.Success {
		n.next[m.From] = max(n.match[m.From]+1, min(n.next[m.From], m.Match))
		n.sendAppend(m.From)
		return
	}
	if m.Match > n.match[m.From] {
		n.match[m.From] = m.Match
		n.maybeCommit()
	}
	if n.next[m.From] <= m.Match {
		n.next[m.From] = m.Match + 1
	}
	if n.next[m.From] <= n.lastIndex() {
		n.sendAppend(m.From)
	}
}

// sendAppend sends the entries from next[p] onwards, or the snapshot if the
// log no longer holds them, and advances next[p] without waiting for the
// reply, so several messages can be in flight. A lost message shows up as a
// rejection, which moves next[p] back.
func (n *Node) sendAppend(p int) {
	next := n.next[p]
	if next <= n.firstIndex() {
		n.send(Message{Type: MsgSnap, To: p, Snapshot: n.snapshot})
		n.next[p] = n.snapshot.Index + 1
		return
	}
	end := min(n.lastIndex()+1, next+maxEntriesPerMsg)
	n.send(Message{
		Type:      MsgApp,
		To:        p,
		PrevIndex: next - 1,
		PrevTerm:  n.termAt(next - 1),
		Entries:   slices.Clone(n.log[next-n.firstIndex() : end-n.firstIndex()]),
		Commit:    n.commit,
	})
	n.next[p] = end
}

// maybeCommit advances commit to the highest index stored on a majority,
// provided that entry is from the current term (§5.4.2, Figure 8).
func (n *Node) maybeCommit() {
	matched := make([]uint64, 0, len(n.cfg.Peers))
	for _, p := range n.cfg.Peers {
		matched = append(matched, n.match[p])
	}
	slices.Sort(matched)
	c := matched[len(matched)-n.quorum()]
	if c > n.commit && n.termAt(c) == n.term {
		n.commit = c
	}
}

func (n *Node) append(entries ...Entry) {
	n.log = append(n.log, entries...)
	n.st.Append(entries)
}

func (n *Node) truncate(from uint64) {
	if from <= n.commit {
		panic(fmt.Sprintf("raft: node %d truncating committed entry %d (commit %d)", n.cfg.ID, from, n.commit))
	}
	n.log = n.log[:from-n.firstIndex()]
	n.st.TruncateFrom(from)
}

func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

func (n *Node) resetElectionTimer() {
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand.IntN(n.cfg.ElectionTicks)
}

func (n *Node) peers() []int {
	ps := make([]int, 0, len(n.cfg.Peers)-1)
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			ps = append(ps, p)
		}
	}
	return ps
}

func (n *Node) hardState() HardState   { return HardState{Term: n.term, Vote: n.votedFor} }
func (n *Node) quorum() int            { return len(n.cfg.Peers)/2 + 1 }
func (n *Node) firstIndex() uint64     { return n.log[0].Index }
func (n *Node) lastIndex() uint64      { return n.log[len(n.log)-1].Index }
func (n *Node) lastTerm() uint64       { return n.log[len(n.log)-1].Term }
func (n *Node) termAt(i uint64) uint64 { return n.log[i-n.firstIndex()].Term }
