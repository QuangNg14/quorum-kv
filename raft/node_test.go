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
		Peers:          []int{1, 2, 3},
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

// electAsLeader runs n's election timer down and grants it node 2's vote.
func electAsLeader(t *testing.T, n *Node) {
	t.Helper()
	for n.State() != Candidate {
		n.Tick()
	}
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
	full := Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: []Entry{{1, 1, nil}, {2, 1, nil}, {3, 1, nil}}}
	stale := Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: []Entry{{1, 1, nil}}}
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
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 2, PrevIndex: 1, PrevTerm: 1, Entries: []Entry{{2, 2, []byte("x")}}})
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
	log := []Entry{{1, 1, nil}, {2, 1, nil}, {3, 1, nil}}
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
