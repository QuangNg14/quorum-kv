package kv

import (
	"encoding/json"
	"errors"

	"github.com/QuangNg14/quorum-kv/raft"
)

var (
	ErrNotLeader = errors.New("not the leader")
	// ErrLeaderChanged means the request's log entry was replaced by another
	// leader's entry, so this attempt did not take effect. The client should
	// retry with the same sequence number.
	ErrLeaderChanged = errors.New("leader changed before the request committed")
)

// Replica runs the state machine on one Raft node. It is not safe for
// concurrent use: the caller serializes Submit, Node.Tick, Node.Step and
// Flush, then sends the messages Flush returns.
type Replica struct {
	Node    *raft.Node
	machine *Machine
	waiting map[uint64]waiter // log index -> request proposed at that index
}

type waiter struct {
	term uint64
	done func(Result, error)
}

func NewReplica(n *raft.Node) *Replica {
	return &Replica{Node: n, machine: NewMachine(), waiting: map[uint64]waiter{}}
}

// Submit proposes op. done is called from a later Flush once the op is
// applied, or immediately if this node is not the leader. Reads go through
// the log too, which keeps them linearizable.
func (r *Replica) Submit(op Op, done func(Result, error)) {
	data, err := json.Marshal(op)
	if err != nil {
		done(Result{}, err)
		return
	}
	index, term, ok := r.Node.Propose(data)
	if !ok {
		done(Result{}, ErrNotLeader)
		return
	}
	r.waiting[index] = waiter{term: term, done: done}
}

// Flush makes the node's state durable, applies newly committed entries,
// completes the requests waiting on them and returns the node's output.
// After an error the replica must be discarded.
func (r *Replica) Flush() (raft.Ready, error) {
	rd, err := r.Node.Ready()
	if err != nil {
		return rd, err
	}
	for _, e := range rd.Entries {
		var res Result
		if len(e.Data) > 0 {
			var op Op
			if err := json.Unmarshal(e.Data, &op); err != nil {
				return rd, err
			}
			res = r.machine.Apply(op)
		}
		if w, ok := r.waiting[e.Index]; ok {
			delete(r.waiting, e.Index)
			if w.term == e.Term {
				w.done(res, nil)
			} else {
				w.done(Result{}, ErrLeaderChanged)
			}
		}
	}
	return rd, nil
}
