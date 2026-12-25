package kv

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/QuangNg14/quorum-kv/raft"
)

var (
	ErrNotLeader = raft.ErrNotLeader
	// ErrLeaderChanged means this node lost track of the request because
	// leadership changed. The request may or may not have taken effect;
	// retrying with the same sequence number is safe.
	ErrLeaderChanged = errors.New("leader changed before the request committed")
	// ErrJoinFailed means the new server did not store the log in time. It
	// was never counted as a member.
	ErrJoinFailed = errors.New("the joining server stopped making progress; check that it is running, reachable and has the same -cluster name")
)

// Replica runs the state machine on one Raft node. It is not safe for
// concurrent use: the caller serializes Submit, ChangeMembers, Node.Tick,
// Node.Step and Flush, then sends the messages Flush returns.
type Replica struct {
	Node          *raft.Node
	machine       *Machine
	waiting       map[uint64]waiter // log index -> write proposed at that index
	reads         []read            // in the order they arrived
	changing      []change
	applied       uint64
	snapshotEvery uint64
}

type waiter struct {
	term uint64
	done func(Result, error)
}

type read struct {
	key          string
	round, index uint64 // what raft.Node.ReadIndex returned
	done         func(Result, error)
}

type change struct {
	member raft.Member
	add    bool
	done   func(error)
}

// NewReplica returns a replica that compacts the log into a snapshot every
// snapshotEvery applied entries, or never if snapshotEvery is 0, and keeps up
// to maxSessions sessions.
func NewReplica(n *raft.Node, snapshotEvery uint64, maxSessions int) *Replica {
	return &Replica{Node: n, machine: NewMachine(maxSessions), waiting: map[uint64]waiter{}, snapshotEvery: snapshotEvery}
}

// Submit starts op. done is called from a later Flush once the op is applied
// or, for a read, once it is safe to answer. If this node is not the leader,
// done is called immediately.
func (r *Replica) Submit(op Op, done func(Result, error)) {
	if op.Kind == Get {
		round, index, ok := r.Node.ReadIndex()
		if !ok {
			done(Result{}, ErrNotLeader)
			return
		}
		r.reads = append(r.reads, read{key: op.Key, round: round, index: index, done: done})
		return
	}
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

// AddMember adds a server to the cluster and RemoveMember takes one out. done
// is called once the change commits or fails.
func (r *Replica) AddMember(m raft.Member, done func(error)) {
	r.changeMembers(change{member: m, add: true, done: done}, r.Node.AddMember(m))
}

func (r *Replica) RemoveMember(id int, done func(error)) {
	r.changeMembers(change{member: raft.Member{ID: id}, done: done}, r.Node.RemoveMember(id))
}

func (r *Replica) changeMembers(c change, err error) {
	if err != nil {
		c.done(err)
		return
	}
	r.changing = append(r.changing, c)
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
		var err error
		if len(e.Data) > 0 {
			var op Op
			if err := json.Unmarshal(e.Data, &op); err != nil {
				return rd, err
			}
			res, err = r.machine.Apply(e.Index, op)
		}
		if w, ok := r.waiting[e.Index]; ok {
			delete(r.waiting, e.Index)
			if w.term == e.Term {
				w.done(res, err)
			} else {
				w.done(Result{}, ErrLeaderChanged)
			}
		}
		r.applied = e.Index
	}
	// Rounds and indexes only grow, so the reads that are ready come first.
	for len(r.reads) > 0 && r.reads[0].round <= rd.ReadRound && r.reads[0].index <= r.applied {
		r.reads[0].done(r.machine.Read(r.reads[0].key), nil)
		r.reads = r.reads[1:]
	}
	r.finishChanges()
	// A node that is no longer leader cannot tell when, or whether, its
	// remaining requests will commit, so it hands them back to the clients.
	if r.Node.State() != raft.Leader {
		for _, i := range slices.Sorted(maps.Keys(r.waiting)) {
			r.waiting[i].done(Result{}, ErrLeaderChanged)
			delete(r.waiting, i)
		}
		for _, one := range r.reads {
			one.done(Result{}, ErrLeaderChanged)
		}
		r.reads = nil
	}
	if r.snapshotEvery > 0 && r.applied-r.Node.SnapshotIndex() >= r.snapshotEvery {
		r.Node.Compact(r.applied, r.machine.Snapshot())
	}
	return rd, nil
}

// finishChanges answers the membership changes that have committed or can no
// longer do so.
func (r *Replica) finishChanges() {
	config, committed := r.Node.Members()
	joining, busy := r.Node.Joining()
	r.changing = slices.DeleteFunc(r.changing, func(c change) bool {
		isMember := config.Has(c.member.ID)
		switch {
		case committed && isMember == c.add:
			c.done(nil)
		case r.Node.State() != raft.Leader:
			c.done(ErrLeaderChanged)
		case c.add && !isMember && !(busy && joining.ID == c.member.ID):
			c.done(ErrJoinFailed)
		default:
			return false
		}
		return true
	})
}
