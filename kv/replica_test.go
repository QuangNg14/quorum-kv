package kv

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/QuangNg14/quorum-kv/raft"
)

// newLeader returns node 1 of three, leading term 1 with its first entry at
// index 1 not committed yet.
func newLeader(t *testing.T) *Replica {
	t.Helper()
	st, err := raft.OpenStorage(raft.NewMemDisk())
	if err != nil {
		t.Fatal(err)
	}
	n := raft.New(raft.Config{ID: 1, Members: []raft.Member{{ID: 1}, {ID: 2}, {ID: 3}}, ElectionTicks: 10, HeartbeatTicks: 1, Rand: rand.New(rand.NewPCG(1, 1))}, st)
	r := NewReplica(n, 0, 10)
	for n.State() == raft.Follower {
		n.Tick()
	}
	n.Step(raft.Message{Type: raft.MsgPreVoteResp, From: 2, To: 1, Term: n.Term(), Success: true})
	n.Step(raft.Message{Type: raft.MsgVoteResp, From: 2, To: 1, Term: n.Term(), Success: true})
	r.Flush()
	return r
}

// TestReadNeedsAMajority checks that a leader answers a read only after a
// majority confirmed that it still leads, and hands it back if it is deposed.
func TestReadNeedsAMajority(t *testing.T) {
	r := newLeader(t)
	ack := func(round uint64) {
		r.Node.Step(raft.Message{Type: raft.MsgAppResp, From: 2, To: 1, Term: 1, Success: true, Match: r.Node.LastIndex(), Round: round})
	}
	flush := func() (round uint64) {
		rd, err := r.Flush()
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range rd.Messages {
			round = m.Round
		}
		return round
	}
	ack(0)
	flush()

	var answers []error
	read := func() {
		r.Submit(Op{Kind: Get, Key: "k"}, func(_ Result, err error) { answers = append(answers, err) })
	}
	read()
	round := flush()
	flush()
	if len(answers) != 0 {
		t.Fatal("answered before anyone confirmed that this node leads")
	}
	ack(round)
	flush()
	if len(answers) != 1 || answers[0] != nil {
		t.Fatalf("answers %v after a majority confirmed, want one without an error", answers)
	}
	read()
	flush()
	r.Node.Step(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 2})
	flush()
	if len(answers) != 2 || !errors.Is(answers[1], ErrLeaderChanged) {
		t.Fatalf("answers %v after another leader took over, want ErrLeaderChanged", answers)
	}
}

// TestReplicaRejectsReplacedEntry covers a leader that is deposed by an
// AppendEntries which, in one message, replaces the entry holding a pending
// request with another client's entry and commits it. The pending request
// must fail rather than receive the other entry's result.
func TestReplicaRejectsReplacedEntry(t *testing.T) {
	r := newLeader(t)
	n := r.Node

	var got error
	r.Submit(Op{Kind: Put, Key: "k", Value: "mine"}, func(_ Result, err error) { got = err })
	r.Flush()

	other, _ := json.Marshal(Op{Kind: Put, Key: "k", Value: "v"})
	n.Step(raft.Message{
		Type: raft.MsgApp, From: 2, To: 1, Term: 2,
		PrevIndex: 1, PrevTerm: 1,
		Entries: []raft.Entry{{Index: 2, Term: 2, Data: other}},
		Commit:  2,
	})
	r.Flush()
	if !errors.Is(got, ErrLeaderChanged) {
		t.Fatalf("pending request got %v, want ErrLeaderChanged", got)
	}
}
