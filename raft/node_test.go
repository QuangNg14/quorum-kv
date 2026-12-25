package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

func newTestNode(t *testing.T, id int, d *MemDisk) *Node {
	t.Helper()
	st, err := OpenStorage(d)
	if err != nil {
		t.Fatal(err)
	}
	return New(Config{
		ID:             id,
		Members:        []Member{{ID: 1}, {ID: 2}, {ID: 3}},
		ElectionTicks:  10,
		HeartbeatTicks: 1,
		Rand:           rand.New(rand.NewPCG(uint64(id), 1)),
	}, st)
}

// diskWith returns a disk holding the given hard state and log.
func diskWith(t *testing.T, hs HardState, entries ...Entry) *MemDisk {
	t.Helper()
	d := NewMemDisk()
	st, err := OpenStorage(d)
	if err != nil {
		t.Fatal(err)
	}
	st.SetHardState(hs)
	st.Append(entries)
	if err := st.Sync(); err != nil {
		t.Fatal(err)
	}
	return d
}

func ready(t *testing.T, n *Node) Ready {
	t.Helper()
	rd, err := n.Ready()
	if err != nil {
		t.Fatal(err)
	}
	return rd
}

func terms(n *Node) []uint64 {
	var ts []uint64
	for i := n.firstIndex() + 1; i <= n.lastIndex(); i++ {
		ts = append(ts, n.termAt(i))
	}
	return ts
}

// electAsLeader runs n's election timer down and grants it node 2's pre-vote
// and vote.
func electAsLeader(t *testing.T, n *Node) {
	t.Helper()
	for n.State() == Follower {
		n.Tick()
	}
	if n.State() != PreCandidate {
		t.Fatalf("after its election timeout the node is a %v, want a pre-candidate", n.State())
	}
	n.Step(Message{Type: MsgPreVoteResp, From: 2, To: n.ID(), Term: n.Term(), Success: true})
	ready(t, n)
	n.Step(Message{Type: MsgVoteResp, From: 2, To: n.ID(), Term: n.Term(), Success: true})
	if n.State() != Leader {
		t.Fatalf("node is %v, want leader", n.State())
	}
}

// TestCommitOnlyCurrentTermByCounting is the scenario of Figure 8: a leader
// must not commit an entry from an earlier term just because a majority
// stores it; it commits once an entry of its own term reaches a majority.
func TestCommitOnlyCurrentTermByCounting(t *testing.T) {
	n := newTestNode(t, 1, diskWith(t, HardState{Term: 3}, Entry{Index: 1, Term: 1}, Entry{Index: 2, Term: 2}))
	electAsLeader(t, n) // term 4, appends a no-op at index 3
	ready(t, n)

	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, Match: 2})
	if n.Commit() != 0 {
		t.Fatalf("commit = %d after a majority stored only the term-2 entry, want 0", n.Commit())
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, Match: 3})
	if n.Commit() != 3 {
		t.Fatalf("commit = %d, want 3", n.Commit())
	}
	if got := ready(t, n).Entries; len(got) != 3 {
		t.Fatalf("applied %d entries, want 3", len(got))
	}
}

// TestVoteRequiresUpToDateLog checks the election restriction of §5.4.1.
func TestVoteRequiresUpToDateLog(t *testing.T) {
	n := newTestNode(t, 1, diskWith(t, HardState{Term: 2}, Entry{Index: 1, Term: 1}, Entry{Index: 2, Term: 2}))
	tests := []struct {
		from              int
		term              uint64
		lastIndex, lastTo uint64
		grant             bool
	}{
		{from: 2, term: 3, lastIndex: 5, lastTo: 1, grant: false}, // longer log, older last term
		{from: 2, term: 4, lastIndex: 1, lastTo: 2, grant: false}, // same last term, shorter
		{from: 3, term: 5, lastIndex: 2, lastTo: 2, grant: true},
		{from: 2, term: 5, lastIndex: 9, lastTo: 9, grant: false}, // already voted in term 5
	}
	for _, tc := range tests {
		n.Step(Message{Type: MsgVote, From: tc.from, To: 1, Term: tc.term, LastIndex: tc.lastIndex, LastTerm: tc.lastTo})
		msgs := ready(t, n).Messages
		if len(msgs) != 1 || msgs[0].Success != tc.grant {
			t.Fatalf("vote request %+v: got %+v, want grant=%v", tc, msgs, tc.grant)
		}
	}
}

// TestVoteSurvivesRestart checks that a node cannot vote twice in one term
// by crashing in between.
func TestVoteSurvivesRestart(t *testing.T) {
	d := NewMemDisk()
	n := newTestNode(t, 1, d)
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 5})
	if msgs := ready(t, n).Messages; !msgs[0].Success {
		t.Fatal("first vote in term 5 was not granted")
	}
	d.Crash(rand.New(rand.NewPCG(1, 1)))

	n = newTestNode(t, 1, d)
	n.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 5})
	if msgs := ready(t, n).Messages; msgs[0].Success {
		t.Fatal("restarted node voted for a second candidate in term 5")
	}
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 5})
	if msgs := ready(t, n).Messages; !msgs[0].Success {
		t.Fatal("restarted node refused to repeat its vote")
	}
}

// TestDelayedAppendDoesNotTruncate checks that an AppendEntries carrying a
// prefix of entries the follower already has leaves the rest of its log.
func TestDelayedAppendDoesNotTruncate(t *testing.T) {
	n := newTestNode(t, 2, NewMemDisk())
	full := Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}}}
	stale := Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: []Entry{{Index: 1, Term: 1}}}
	n.Step(full)
	ready(t, n)
	n.Step(stale)
	msgs := ready(t, n).Messages
	if n.LastIndex() != 3 || !msgs[0].Success || msgs[0].Match != 1 {
		t.Fatalf("after delayed append: last index %d, reply %+v", n.LastIndex(), msgs[0])
	}
}

// TestConflictingEntriesReplacedDurably checks that a follower replaces
// entries that conflict with the leader's and that the replacement survives
// a restart.
func TestConflictingEntriesReplacedDurably(t *testing.T) {
	d := diskWith(t, HardState{Term: 1}, Entry{Index: 1, Term: 1}, Entry{Index: 2, Term: 1}, Entry{Index: 3, Term: 1})
	n := newTestNode(t, 2, d)
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 2, PrevIndex: 1, PrevTerm: 1, Entries: []Entry{{Index: 2, Term: 2, Data: []byte("x")}}})
	ready(t, n)
	if got := terms(n); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("log terms = %v, want [1 2]", got)
	}
	n = newTestNode(t, 2, d)
	if got := terms(n); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("log terms after restart = %v, want [1 2]", got)
	}
}

// TestRejectionHintSkipsConflictingTerm checks that a rejection points the
// leader at the first index of the follower's conflicting term.
func TestRejectionHintSkipsConflictingTerm(t *testing.T) {
	d := diskWith(t, HardState{Term: 2}, Entry{Index: 1, Term: 1}, Entry{Index: 2, Term: 2}, Entry{Index: 3, Term: 2}, Entry{Index: 4, Term: 2})
	n := newTestNode(t, 2, d)
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, PrevIndex: 4, PrevTerm: 3})
	msgs := ready(t, n).Messages
	if msgs[0].Success || msgs[0].Match != 2 {
		t.Fatalf("reply %+v, want rejection with hint 2", msgs[0])
	}
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, PrevIndex: 9})
	msgs = ready(t, n).Messages
	if msgs[0].Success || msgs[0].Match != 5 {
		t.Fatalf("reply %+v, want rejection with hint 5", msgs[0])
	}
}

// TestMinorityLeaderStepsDown checks that a leader that hears from no
// follower for an election timeout stops accepting proposals.
func TestMinorityLeaderStepsDown(t *testing.T) {
	n := newTestNode(t, 1, NewMemDisk())
	electAsLeader(t, n)
	for range 2 * n.cfg.ElectionTicks {
		n.Tick()
	}
	if _, _, ok := n.Propose([]byte("x")); ok || n.State() == Leader {
		t.Fatalf("isolated node is still %v", n.State())
	}
}

func TestInstallSnapshot(t *testing.T) {
	log := []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}}
	tests := []struct {
		name      string
		snap      Snapshot
		wantTerms []uint64 // terms of entries kept after the snapshot
	}{
		{"conflicting log is discarded", Snapshot{Index: 2, Term: 2, Data: []byte("s")}, nil},
		{"matching suffix is kept", Snapshot{Index: 2, Term: 1, Data: []byte("s")}, []uint64{1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := diskWith(t, HardState{Term: 1}, log...)
			n := newTestNode(t, 2, d)
			n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 2, Snapshot: tc.snap})
			rd := ready(t, n)
			if rd.Snapshot == nil || rd.Snapshot.Index != 2 || n.Commit() != 2 {
				t.Fatalf("snapshot %+v, commit %d", rd.Snapshot, n.Commit())
			}
			if m := rd.Messages[0]; !m.Success || m.Match != 2 {
				t.Fatalf("reply %+v", m)
			}
			if got := terms(n); !slices.Equal(got, tc.wantTerms) {
				t.Fatalf("log terms = %v, want %v", got, tc.wantTerms)
			}
			n = newTestNode(t, 2, d)
			rd = ready(t, n)
			if rd.Snapshot == nil || string(rd.Snapshot.Data) != "s" || !slices.Equal(terms(n), tc.wantTerms) {
				t.Fatalf("after restart: snapshot %+v, log terms %v", rd.Snapshot, terms(n))
			}
		})
	}
}

func TestLeaderSendsSnapshotToLaggingFollower(t *testing.T) {
	n := newTestNode(t, 1, diskWith(t, HardState{Term: 1}, Entry{Index: 1, Term: 1}, Entry{Index: 2, Term: 1}))
	electAsLeader(t, n) // no-op at index 3
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: n.Term(), Success: true, Match: 3})
	ready(t, n)
	n.Compact(3, []byte("state"))

	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: n.Term(), Match: 1})
	msgs := ready(t, n).Messages
	if len(msgs) == 0 || msgs[0].Type != MsgSnap || msgs[0].Snapshot.Index != 3 || string(msgs[0].Snapshot.Data) != "state" {
		t.Fatalf("messages %+v, want a snapshot at index 3", msgs)
	}
}

// TestDeafNodeDoesNotDisturbLeader is a one-way partition: node 3 can send
// but hears nothing, like a node whose peers still use its old address. It
// must not depose a leader that the majority follows, and it must rejoin
// without an election once it can hear again.
func TestDeafNodeDoesNotDisturbLeader(t *testing.T) {
	nodes := map[int]*Node{}
	for id := 1; id <= 3; id++ {
		nodes[id] = newTestNode(t, id, NewMemDisk())
	}
	deaf := 0
	run := func(ticks int) {
		for range ticks {
			for id := 1; id <= 3; id++ {
				nodes[id].Tick()
			}
			for range 4 { // enough rounds for a request, its reply and what follows
				for id := 1; id <= 3; id++ {
					for _, m := range ready(t, nodes[id]).Messages {
						if m.To != deaf {
							nodes[m.To].Step(m)
						}
					}
				}
			}
		}
	}
	run(100)
	leader, term := nodes[1].Leader(), nodes[1].Term()
	if leader == 0 {
		t.Fatal("no leader")
	}
	deaf = leader%3 + 1
	run(500)
	for id, n := range nodes {
		if n.Term() != term || id != deaf && n.Leader() != leader {
			t.Errorf("node %d: term %d, leader %d; want term %d, leader %d", id, n.Term(), n.Leader(), term, leader)
		}
	}
	if s := nodes[deaf].State(); s != PreCandidate {
		t.Errorf("the deaf node is a %v, want a pre-candidate", s)
	}
	deaf = 0
	run(20)
	for id, n := range nodes {
		if n.Term() != term || n.Leader() != leader {
			t.Errorf("after healing, node %d: term %d, leader %d; want term %d, leader %d", id, n.Term(), n.Leader(), term, leader)
		}
	}
}

// TestPreVoteAnswers covers who gets a pre-vote, and that giving one changes
// nothing the node must remember.
func TestPreVoteAnswers(t *testing.T) {
	const term = 5
	follower := func(silentTicks int) *Node {
		n := newTestNode(t, 1, diskWith(t, HardState{Term: term}, Entry{Index: 1, Term: 4}, Entry{Index: 2, Term: 4}))
		n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: term, PrevIndex: 2, PrevTerm: 4})
		for range silentTicks {
			n.elapsed++ // not Tick, which would start its own pre-campaign
		}
		ready(t, n)
		return n
	}
	for _, c := range []struct {
		name          string
		silent        int
		term, lastIdx uint64
		want          bool
	}{
		{"leader heard from recently", 9, term, 2, false},
		{"leader silent for an election timeout", 10, term, 2, true},
		{"candidate's log is behind", 10, term, 1, false},
		{"candidate's term is old", 10, term - 1, 2, false},
	} {
		n := follower(c.silent)
		n.Step(Message{Type: MsgPreVote, From: 3, To: 1, Term: c.term, LastIndex: c.lastIdx, LastTerm: 4})
		msgs := ready(t, n).Messages
		if len(msgs) != 1 || msgs[0].Type != MsgPreVoteResp || msgs[0].Success != c.want || msgs[0].Term != term {
			t.Errorf("%s: answered %+v, want success=%v in term %d", c.name, msgs, c.want, term)
		}
		if n.term != term || n.votedFor != 0 || n.elapsed != c.silent {
			t.Errorf("%s: a pre-vote changed term, vote or timer to %d, %d, %d", c.name, n.term, n.votedFor, n.elapsed)
		}
	}

	leader := newTestNode(t, 1, NewMemDisk())
	electAsLeader(t, leader)
	ready(t, leader)
	leader.Step(Message{Type: MsgPreVote, From: 3, To: 1, Term: leader.Term(), LastIndex: 9, LastTerm: 9})
	if msgs := ready(t, leader).Messages; len(msgs) != 1 || msgs[0].Success || leader.State() != Leader {
		t.Errorf("a leader answered %+v and is now a %v; want a refusal", msgs, leader.State())
	}
}

// ack has peer from answer everything n has sent it so far.
func ack(n *Node, from int) {
	n.Step(Message{Type: MsgAppResp, From: from, To: n.ID(), Term: n.Term(), Success: true, Match: n.LastIndex(), Round: n.readRound})
}

// settledLeader returns node 1 leading term 1 with its first entry committed.
func settledLeader(t *testing.T) *Node {
	t.Helper()
	n := newTestNode(t, 1, NewMemDisk())
	electAsLeader(t, n)
	ready(t, n)
	ack(n, 2)
	ready(t, n)
	return n
}

// TestReadWaitsForMajority checks that a read is not confirmed by the leader
// alone, nor by an answer to a message sent before the read arrived: another
// leader may have been elected in between.
func TestReadWaitsForMajority(t *testing.T) {
	n := settledLeader(t)
	n.broadcast()
	before := ready(t, n).Messages[0].Round
	round, index, ok := n.ReadIndex()
	if !ok || index != n.Commit() {
		t.Fatalf("ReadIndex = %d, %d, %v; want index %d", round, index, ok, n.Commit())
	}
	rd := ready(t, n)
	if len(rd.Messages) != 2 || rd.Messages[0].Round != round {
		t.Fatalf("messages %+v, want one to each follower with round %d", rd.Messages, round)
	}
	late := Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Success: true, Match: 1, Round: before}
	n.Step(late)
	if got := ready(t, n).ReadRound; got >= round {
		t.Fatalf("an answer to round %d confirmed round %d", before, round)
	}
	late.Round = round
	n.Step(late)
	if got := ready(t, n).ReadRound; got != round {
		t.Fatalf("confirmed round %d after a majority answered, want %d", got, round)
	}
}

// TestNewLeaderReadsAfterItsFirstEntry covers a leader that does not know yet
// that an earlier leader committed the last entries it holds.
func TestNewLeaderReadsAfterItsFirstEntry(t *testing.T) {
	n := newTestNode(t, 1, diskWith(t, HardState{Term: 1}, Entry{Index: 1, Term: 1}, Entry{Index: 2, Term: 1}))
	electAsLeader(t, n)
	if _, index, _ := n.ReadIndex(); index != 3 {
		t.Fatalf("read index %d with commit %d, want 3, the leader's first entry", index, n.Commit())
	}
}

func members(n *Node) (ids []int) {
	c, _ := n.Members()
	for _, m := range c.Members {
		ids = append(ids, m.ID)
	}
	return ids
}

// TestJoiningServerDoesNotCount checks that a new server is brought up to
// date before it is a member, and that it cannot help commit until then.
func TestJoiningServerDoesNotCount(t *testing.T) {
	n := settledLeader(t)
	for range 3 * maxEntriesPerMsg {
		n.Propose([]byte("x"))
	}
	if err := n.AddMember(Member{ID: 4, Addr: "d"}); err != nil {
		t.Fatal(err)
	}
	commit := n.Commit()
	n.Step(Message{Type: MsgAppResp, From: 4, To: 1, Term: 1, Success: true, Match: 2 * maxEntriesPerMsg})
	if n.Commit() != commit {
		t.Fatal("a server that is not a member helped to commit")
	}
	if got := members(n); !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("members %v with the new server more than one message behind", got)
	}
	n.Step(Message{Type: MsgAppResp, From: 4, To: 1, Term: 1, Success: true, Match: 2*maxEntriesPerMsg + 2})
	if got := members(n); !slices.Equal(got, []int{1, 2, 3, 4}) {
		t.Fatalf("members %v once it caught up, want it in", got)
	}
	ack(n, 2) // two of four
	if _, settled := n.Members(); settled {
		t.Fatal("the change committed with two copies out of four")
	}
	ack(n, 3)
	if _, settled := n.Members(); !settled {
		t.Fatal("the change did not commit with three copies out of four")
	}
}

func TestStalledJoinIsAbandoned(t *testing.T) {
	n := settledLeader(t)
	if err := n.AddMember(Member{ID: 4}); err != nil {
		t.Fatal(err)
	}
	for range joinPatience*n.cfg.ElectionTicks + 1 {
		n.Tick()
		ack(n, 2)
	}
	if _, busy := n.Joining(); busy || !slices.Equal(members(n), []int{1, 2, 3}) {
		t.Fatalf("still joining %v, members %v", busy, members(n))
	}
}

// TestCopiesTheLeaderNeverSentDoNotCount acknowledges an entry that does not
// exist yet, as a node of another cluster with the same ID could.
func TestCopiesTheLeaderNeverSentDoNotCount(t *testing.T) {
	n := newTestNode(t, 1, NewMemDisk())
	electAsLeader(t, n)
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: n.Term(), Success: true, Match: 150})
	if n.Commit() != 0 {
		t.Errorf("committed up to %d with one real copy", n.Commit())
	}
	for range n.cfg.HeartbeatTicks {
		n.Tick() // sends to node 2 from where it is thought to be
	}
	ack(n, 2)
	if n.Commit() != n.LastIndex() {
		t.Errorf("commit %d of %d after a real copy", n.Commit(), n.LastIndex())
	}
}

func TestMembershipChangeRules(t *testing.T) {
	n := newTestNode(t, 1, NewMemDisk())
	if err := n.RemoveMember(3); err != ErrNotLeader {
		t.Errorf("follower: %v", err)
	}
	electAsLeader(t, n)
	// Committed entries of an earlier term are not enough: the flaw in the
	// first published version of single-server changes.
	if err := n.RemoveMember(3); err != ErrNewLeader {
		t.Errorf("before the leader committed in its term: %v", err)
	}
	if err := n.AddMember(Member{ID: 4}); err != ErrNewLeader {
		t.Errorf("before the leader committed in its term: %v", err)
	}
	ack(n, 2)
	if err := n.RemoveMember(3); err != nil {
		t.Fatal(err)
	}
	if err := n.AddMember(Member{ID: 4}); err != ErrChangePending {
		t.Errorf("while a change is pending: %v", err)
	}
	ack(n, 2)
	if err := n.AddMember(Member{ID: 3}); err != ErrRetiredID {
		t.Errorf("adding an ID that was removed: %v", err)
	}
}

// TestRemovalKeepsAReachableMajority covers removing a healthy member while
// another one is down, which would leave a cluster that can never commit
// again, not even to undo the change. Removing the one that is down is fine.
func TestRemovalKeepsAReachableMajority(t *testing.T) {
	n := settledLeader(t)
	for range 3 * n.cfg.ElectionTicks {
		n.Tick()
		ack(n, 2)
	}
	if err := n.RemoveMember(2); err != ErrNoMajority {
		t.Errorf("removing node 2 while node 3 is down: %v, want ErrNoMajority", err)
	}
	if err := n.RemoveMember(3); err != nil {
		t.Errorf("removing node 3, which is down: %v", err)
	}
}

// TestLeaderRemovesItself checks that the leader does not count its own copy
// of the change, steps down once it commits, and does not run again.
func TestLeaderRemovesItself(t *testing.T) {
	n := settledLeader(t)
	ack(n, 3)
	if err := n.RemoveMember(1); err != nil {
		t.Fatal(err)
	}
	ack(n, 2)
	if _, settled := n.Members(); settled || n.State() != Leader {
		t.Fatalf("settled %v, state %v with one copy among the two members left", settled, n.State())
	}
	ack(n, 3)
	if _, settled := n.Members(); !settled || n.State() != Follower {
		t.Fatalf("settled %v, state %v after both members stored the change", settled, n.State())
	}
	for range 5 * n.cfg.ElectionTicks {
		n.Tick()
	}
	if n.State() != Follower {
		t.Fatalf("the removed node became a %v", n.State())
	}
}

// TestMembershipFollowsTheLog checks that a follower uses a membership as
// soon as it is in its log, goes back when the entry is replaced, and finds
// it again after compaction and a restart.
func TestMembershipFollowsTheLog(t *testing.T) {
	d := NewMemDisk()
	n := newTestNode(t, 2, d)
	four := &Membership{Members: []Member{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}}}
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1, Config: four}}})
	if got := members(n); len(got) != 4 {
		t.Fatalf("members %v, want four", got)
	}
	n.Step(Message{Type: MsgApp, From: 3, To: 2, Term: 2, PrevIndex: 1, PrevTerm: 1, Entries: []Entry{{Index: 2, Term: 2}}})
	if got := members(n); !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("members %v after the change was replaced, want the first three", got)
	}
	n.Step(Message{Type: MsgApp, From: 3, To: 2, Term: 2, PrevIndex: 2, PrevTerm: 2, Entries: []Entry{{Index: 3, Term: 2, Config: four}, {Index: 4, Term: 2}}, Commit: 4})
	ready(t, n)
	n.Compact(4, []byte("s"))
	ready(t, n)
	n = newTestNode(t, 2, d)
	if got := members(n); len(got) != 4 {
		t.Fatalf("members %v after compaction and restart, want four", got)
	}
}

// TestSnapshotIsNotResentWhileInFlight checks that a follower still waiting
// for a snapshot, which rejects every heartbeat until it arrives, does not
// make the leader send the whole state again each time.
func TestSnapshotIsNotResentWhileInFlight(t *testing.T) {
	n := settledLeader(t)
	n.Compact(1, []byte("state"))
	count := func(ticks int) (sent int) {
		for range ticks {
			n.Tick()
			ack(n, 2)
			n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 1, Match: 1}) // has nothing
			for _, m := range ready(t, n).Messages {
				if m.Type == MsgSnap {
					sent++
				}
			}
		}
		return sent
	}
	if got := count(snapshotRetry*n.cfg.ElectionTicks - 1); got != 1 {
		t.Errorf("sent the snapshot %d times while it could be in flight, want once", got)
	}
	if got := count(3); got != 1 {
		t.Errorf("sent the snapshot %d times after the retry time, want once", got)
	}
}
