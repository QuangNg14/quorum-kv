package kv

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/QuangNg14/quorum-kv/raft"
)

// TestReplicaRejectsReplacedEntry covers a leader that is deposed by an
// AppendEntries which, in one message, replaces the entry holding a pending
// request with another client's entry and commits it. The pending request
// must fail rather than receive the other entry's result.
func TestReplicaRejectsReplacedEntry(t *testing.T) {
	st, err := raft.OpenStorage(raft.NewMemDisk())
	if err != nil {
		t.Fatal(err)
	}
	n := raft.New(raft.Config{ID: 1, Peers: []int{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 1, Rand: rand.New(rand.NewPCG(1, 1))}, st)
	r := NewReplica(n, 0)
	for n.State() != raft.Candidate {
		n.Tick()
	}
	n.Step(raft.Message{Type: raft.MsgVoteResp, From: 2, To: 1, Term: n.Term(), Success: true})
	r.Flush() // leader in term 1 with its no-op at index 1

	var got error
	r.Submit(Op{Kind: Get, Key: "k", Client: 1, Seq: 1}, func(_ Result, err error) { got = err })
	r.Flush()

	other, _ := json.Marshal(Op{Kind: Put, Key: "k", Value: "v", Client: 2, Seq: 1})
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
