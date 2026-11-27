package kv

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/QuangNg14/quorum-kv/raft"
)

var (
	ErrNotLeader = errors.New("not the leader")
	// ErrLeaderChanged means this node lost track of the request because
	// leadership changed. The request may or may not have taken effect;
	// retrying with the same sequence number is safe.
	ErrLeaderChanged = errors.New("leader changed before the request committed")
)

// Replica runs the state machine on one Raft node. It is not safe for
// concurrent use: the caller serializes Submit, Node.Tick, Node.Step and
// Flush, then sends the messages Flush returns.
type Replica struct {
	Node          *raft.Node
	machine       *Machine
	waiting       map[uint64]waiter // log index -> request proposed at that index
	applied       uint64
	snapshotEvery uint64
}

type waiter struct {
	term uint64
	done func(Result, error)
}

// NewReplica returns a replica that compacts the log into a snapshot every
// snapshotEvery applied entries, or never if snapshotEvery is 0.
func NewReplica(n *raft.Node, snapshotEvery uint64) *Replica {
	return &Replica{Node: n, machine: NewMachine(), waiting: map[uint64]waiter{}, snapshotEvery: snapshotEvery}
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
	if s := rd.Snapshot; s != nil {
		if err := r.machine.Restore(s.Data); err != nil {
			return rd, err
		}
		r.applied = s.Index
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
		r.applied = e.Index
	}
	// A node that is no longer leader cannot tell when, or whether, its
	// remaining requests will commit, so it hands them back to the clients.
	if r.Node.State() != raft.Leader && len(r.waiting) > 0 {
		indexes := slices.Sorted(maps.Keys(r.waiting))
		for _, i := range indexes {
			r.waiting[i].done(Result{}, ErrLeaderChanged)
			delete(r.waiting, i)
		}
	}
	if r.snapshotEvery > 0 && r.applied-r.Node.SnapshotIndex() >= r.snapshotEvery {
		r.Node.Compact(r.applied, r.machine.Snapshot())
	}
	return rd, nil
}
