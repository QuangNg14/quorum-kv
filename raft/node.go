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
	Follower     State = iota
	PreCandidate       // asking whether an election could succeed, before starting one
	Candidate
	Leader
)

func (s State) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[s]
}

type Config struct {
	ID int // non-zero
	// Members is the cluster's first membership, the same on every server. It
	// applies until the log or snapshot holds one. A server that joins a
	// running cluster leaves it empty and learns the membership from the log.
	Members []Member
	// A follower or candidate asks for an election after a randomized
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
	// ReadRound is the highest round that proved this node still led when the
	// round began. Reads that ReadIndex assigned to it, or to an earlier one,
	// may be answered once their index is applied.
	ReadRound uint64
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

	config      Membership // the latest in log, or else in snapshot, or else cfg.Members
	configIndex uint64

	clock     int // ticks since the node started
	elapsed   int // ticks since the election timer was reset
	timeout   int
	heartbeat int

	votes map[int]bool // candidate or pre-candidate: votes granted this round

	// Leader only.
	next      map[int]uint64 // next index to send to each peer
	match     map[int]uint64 // highest index known replicated on each peer
	acked     map[int]uint64 // latest read round each peer has answered
	active    map[int]bool   // peers heard from in the current check-quorum window
	wasActive map[int]bool   // and in the one before it
	snapSent  map[int]int    // clock when each peer was last sent a snapshot
	termStart uint64         // index of the first entry of this term
	joining   *Member        // server being brought up to date before it may vote
	joinIdle  int            // ticks since joining last stored something new

	readRound  uint64 // never reused, so answers to an old round cannot confirm a new one
	readQueued bool   // readRound has not been sent to every peer yet

	msgs []Message
}

// New creates a node from the state recovered by st.
func New(cfg Config, st *Storage) *Node {
	hs, snap, entries := st.State()
	n := &Node{cfg: cfg, st: st, term: hs.Term, votedFor: hs.Vote, snapshot: snap}
	n.log = append([]Entry{{Index: snap.Index, Term: snap.Term}}, entries...)
	n.commit, n.applied, n.restore = snap.Index, snap.Index, snap.Index > 0
	n.config, n.configIndex = n.configAt(n.lastIndex())
	n.becomeFollower(n.term, 0)
	return n
}

func (n *Node) ID() int           { return n.cfg.ID }
func (n *Node) Term() uint64      { return n.term }
func (n *Node) State() State      { return n.state }
func (n *Node) Leader() int       { return n.leader }
func (n *Node) Commit() uint64    { return n.commit }
func (n *Node) LastIndex() uint64 { return n.lastIndex() }

// Lag returns how many log entries each follower is missing as far as this
// leader knows, or nil if this node does not lead.
func (n *Node) Lag() map[int]uint64 {
	if n.state != Leader {
		return nil
	}
	lag := map[int]uint64{}
	for _, p := range n.followers() {
		lag[p] = n.lastIndex() - n.match[p]
	}
	return lag
}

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
	n.clock++
	n.elapsed++
	if n.state != Leader {
		if n.elapsed >= n.timeout {
			if n.electable() {
				n.preCampaign()
			} else {
				n.becomeFollower(n.term, 0)
			}
			return
		}
		// RPCs are retried when no response arrives (§5.1), so a lost vote
		// request does not cost a whole election timeout.
		if n.state != Follower {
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
		n.broadcast()
	}
	if n.joining != nil {
		if n.joinIdle++; n.joinIdle > joinPatience*n.cfg.ElectionTicks {
			n.joining = nil
		}
	}
	// A leader that has not heard from a majority for an election timeout
	// steps down, so its clients find out that it can no longer commit.
	if n.elapsed >= n.cfg.ElectionTicks {
		n.elapsed = 0
		if !n.config.majority(func(id int) bool { return n.active[id] }) {
			n.becomeFollower(n.term, 0)
			return
		}
		n.wasActive, n.active = n.active, map[int]bool{n.cfg.ID: true}
	}
}

// Propose appends data to the log if this node is the leader and returns
// the index and term the entry will have if it commits.
func (n *Node) Propose(data []byte) (index, term uint64, ok bool) {
	if n.state != Leader {
		return 0, 0, false
	}
	index = n.propose(Entry{Data: data})
	return index, n.term, true
}

func (n *Node) propose(e Entry) uint64 {
	e.Index, e.Term = n.lastIndex()+1, n.term
	n.append(e)
	n.match[n.cfg.ID] = e.Index
	n.maybeCommit()
	return e.Index
}

// ReadIndex starts a linearizable read that writes nothing to the log (§6.4).
// The read may be answered from the state machine once Ready reports the
// returned round or a later one, and index has been applied.
//
// The round proves that no newer leader existed when the read arrived: a
// majority answers it in this term, and electing another leader needs one of
// them. The index covers every write acknowledged before the read arrived.
// A new leader may not know how far its predecessor committed, but its own
// first entry comes after all of that.
func (n *Node) ReadIndex() (round, index uint64, ok bool) {
	if n.state != Leader {
		return 0, 0, false
	}
	if !n.readQueued { // reads that arrive before the next Ready share a round
		n.readRound++
		n.acked[n.cfg.ID] = n.readRound
		n.readQueued = true
	}
	return n.readRound, max(n.commit, n.termStart), true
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
	case MsgPreVote:
		n.handlePreVote(m)
	case MsgPreVoteResp:
		n.handlePreVoteResp(m)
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
	config, _ := n.configAt(index)
	n.snapshot = Snapshot{Index: index, Term: n.termAt(index), Config: config, Data: data}
	n.log = append([]Entry{{Index: index, Term: n.snapshot.Term}}, n.log[index-n.firstIndex()+1:]...)
	n.st.SaveSnapshot(n.snapshot, n.hardState(), n.log[1:])
}

// Ready syncs storage, then returns pending messages and newly committed
// entries. If it returns an error the node's durable state is unknown and
// the node must not be used again.
func (n *Node) Ready() (Ready, error) {
	if n.state == Leader {
		for _, p := range n.followers() {
			if n.next[p] <= n.lastIndex() || n.readQueued {
				n.sendAppend(p)
			}
		}
	}
	n.readQueued = false
	if err := n.st.Sync(); err != nil {
		return Ready{}, err
	}
	rd := Ready{Messages: n.msgs}
	n.msgs = nil
	if n.state == Leader {
		rd.ReadRound = n.config.reached(n.acked)
	}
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

// preCampaign asks the other nodes whether they would vote for this one, and
// starts an election only if a majority would. A node that cannot hear a
// healthy leader would otherwise keep raising its term, and each higher term
// deposes that leader (Ongaro's dissertation, §9.6). Pre-votes change no
// durable state, so they cannot affect safety.
func (n *Node) preCampaign() {
	n.state = PreCandidate
	n.leader = 0
	n.resetElectionTimer()
	n.heartbeat = 0
	n.votes = map[int]bool{n.cfg.ID: true}
	if n.elected() {
		n.campaign()
		return
	}
	n.requestVotes()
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
	if n.elected() {
		n.becomeLeader()
		return
	}
	n.requestVotes()
}

func (n *Node) elected() bool { return n.config.majority(func(id int) bool { return n.votes[id] }) }

func (n *Node) requestVotes() {
	kind := MsgVote
	if n.state == PreCandidate {
		kind = MsgPreVote
	}
	for _, p := range n.others() {
		if !n.votes[p] {
			n.send(Message{Type: kind, To: p, LastIndex: n.lastIndex(), LastTerm: n.lastTerm()})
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
	n.joining = nil
	n.resetElectionTimer()
}

func (n *Node) becomeLeader() {
	n.state = Leader
	n.leader = n.cfg.ID
	n.heartbeat = 0
	n.elapsed = 0
	n.active = map[int]bool{n.cfg.ID: true}
	n.wasActive = nil
	n.next = map[int]uint64{}
	n.match = map[int]uint64{}
	n.acked = map[int]uint64{n.cfg.ID: n.readRound}
	n.snapSent = map[int]int{}
	for _, m := range n.config.Members {
		n.track(m.ID)
	}
	n.termStart = n.lastIndex() + 1
	// A leader may only count replicas for entries of its own term (§5.4.2),
	// so it needs an entry of its own to commit whatever earlier entries it
	// holds. Using the membership for it also puts the first one, which came
	// from the command line, into the log, where a joining server finds it.
	config := n.config
	n.propose(Entry{Config: &config})
}

// upToDate reports whether the sender's log is at least as complete as this
// node's (§5.4.1).
func (n *Node) upToDate(m Message) bool {
	return m.LastTerm > n.lastTerm() || m.LastTerm == n.lastTerm() && m.LastIndex >= n.lastIndex()
}

// handlePreVote refuses while this node leads or has heard from a leader
// within an election timeout. The answer carries this node's term, so a
// sender with an older one catches up.
func (n *Node) handlePreVote(m Message) {
	noLeader := n.leader == 0 || n.state != Leader && n.elapsed >= n.cfg.ElectionTicks
	n.send(Message{Type: MsgPreVoteResp, To: m.From, Success: m.Term == n.term && noLeader && n.upToDate(m)})
}

func (n *Node) handlePreVoteResp(m Message) {
	if n.state != PreCandidate || m.Term != n.term || !m.Success {
		return
	}
	n.votes[m.From] = true
	if n.elected() {
		n.campaign()
	}
}

func (n *Node) handleVote(m Message) {
	grant := m.Term == n.term && (n.votedFor == 0 || n.votedFor == m.From) && n.upToDate(m)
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
	if n.elected() {
		n.becomeLeader()
	}
}

func (n *Node) handleAppend(m Message) {
	if m.Term < n.term {
		n.send(Message{Type: MsgAppResp, To: m.From})
		return
	}
	n.becomeFollower(m.Term, m.From)
	reply := Message{Type: MsgAppResp, To: m.From, Round: m.Round}

	prev, prevTerm, entries := m.PrevIndex, m.PrevTerm, m.Entries
	if prev < n.firstIndex() {
		// Entries up to firstIndex are committed, so they match the leader's.
		skip := min(n.firstIndex()-prev, uint64(len(entries)))
		entries = entries[skip:]
		prev, prevTerm = n.firstIndex(), n.log[0].Term
	}
	if prev > n.lastIndex() {
		reply.Match = n.lastIndex() + 1
		n.send(reply)
		return
	}
	if t := n.termAt(prev); t != prevTerm {
		// Ask the leader to back up past every entry of the conflicting term.
		hint := prev
		for hint > n.firstIndex()+1 && n.termAt(hint-1) == t {
			hint--
		}
		reply.Match = hint
		n.send(reply)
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
	reply.Success, reply.Match = true, last
	n.send(reply)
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
		n.config, n.configIndex = n.configAt(n.lastIndex())
		n.st.SaveSnapshot(s, n.hardState(), n.log[1:])
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Match: s.Index, Round: m.Round})
}

func (n *Node) handleAppendResp(m Message) {
	if n.state != Leader || m.Term != n.term || !slices.Contains(n.followers(), m.From) {
		return
	}
	// No follower can hold more than the leader of its term. A node of another
	// cluster with the same IDs can, and must not count towards a majority.
	if m.Success && m.Match > n.lastIndex() {
		return
	}
	n.active[m.From] = true
	n.acked[m.From] = max(n.acked[m.From], m.Round)
	if !m.Success {
		next := max(n.match[m.From]+1, min(n.next[m.From], m.Match))
		if sent, ok := n.snapSent[m.From]; ok && next <= n.firstIndex() && n.clock-sent < snapshotRetry*n.cfg.ElectionTicks {
			return // the snapshot it needs is probably still on its way
		}
		n.next[m.From] = next
		n.sendAppend(m.From)
		return
	}
	if m.Match > n.match[m.From] {
		n.match[m.From] = m.Match
		if n.joining != nil && n.joining.ID == m.From {
			n.joinIdle = 0
			n.admit()
		}
		n.maybeCommit()
		if n.state != Leader { // it removed itself, and that just committed
			return
		}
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
		n.send(Message{Type: MsgSnap, To: p, Snapshot: n.snapshot, Round: n.readRound})
		n.next[p] = n.snapshot.Index + 1
		n.snapSent[p] = n.clock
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
		Round:     n.readRound,
	})
	n.next[p] = end
}

// maybeCommit advances commit to the highest index stored on a majority,
// provided that entry is from the current term (§5.4.2, Figure 8).
func (n *Node) maybeCommit() {
	c := n.config.reached(n.match)
	if c <= n.commit || n.termAt(c) != n.term {
		return
	}
	n.commit = c
	if n.configIndex <= n.commit && !n.config.Has(n.cfg.ID) {
		n.broadcast() // tell the others that this node's removal committed
		n.becomeFollower(n.term, 0)
	}
}

func (n *Node) broadcast() {
	for _, p := range n.followers() {
		n.sendAppend(p)
	}
}

func (n *Node) append(entries ...Entry) {
	n.log = append(n.log, entries...)
	n.st.Append(entries)
	for _, e := range entries {
		if e.Config != nil {
			n.setConfig(*e.Config, e.Index)
		}
	}
}

func (n *Node) truncate(from uint64) {
	if from <= n.commit {
		panic(fmt.Sprintf("raft: node %d truncating committed entry %d (commit %d)", n.cfg.ID, from, n.commit))
	}
	n.log = n.log[:from-n.firstIndex()]
	n.st.TruncateFrom(from)
	n.config, n.configIndex = n.configAt(n.lastIndex())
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

// others returns the members except this node.
func (n *Node) others() []int {
	ids := make([]int, 0, len(n.config.Members)+1)
	for _, m := range n.config.Members {
		if m.ID != n.cfg.ID {
			ids = append(ids, m.ID)
		}
	}
	return ids
}

// followers returns everyone the leader replicates to: the other members and
// a server that is joining.
func (n *Node) followers() []int {
	ids := n.others()
	if n.joining != nil {
		ids = append(ids, n.joining.ID)
	}
	return ids
}

func (n *Node) hardState() HardState   { return HardState{Term: n.term, Vote: n.votedFor} }
func (n *Node) firstIndex() uint64     { return n.log[0].Index }
func (n *Node) lastIndex() uint64      { return n.log[len(n.log)-1].Index }
func (n *Node) lastTerm() uint64       { return n.log[len(n.log)-1].Term }
func (n *Node) termAt(i uint64) uint64 { return n.log[i-n.firstIndex()].Term }
