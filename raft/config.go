package raft

import (
	"errors"
	"slices"
)

// Member is one voting server. Raft itself uses only the ID; Addr tells the
// caller where to send that server's messages.
type Member struct {
	ID   int    `json:"id"`
	Addr string `json:"addr,omitempty"`
}

// Membership is the set of servers whose votes and copies count. It is
// replicated as a log entry, and each server uses the latest one in its log
// whether or not it has committed (Ongaro's dissertation, §4.1).
type Membership struct {
	Members []Member `json:"members"` // sorted by ID
	// Removed IDs can never return. A server that comes back with an empty
	// disk under its old ID has forgotten how it voted and what it stored.
	Removed []int `json:"removed,omitempty"`
}

func (c Membership) Has(id int) bool {
	return slices.ContainsFunc(c.Members, func(m Member) bool { return m.ID == id })
}

var (
	ErrNotLeader     = errors.New("not the leader")
	ErrNewLeader     = errors.New("the leader was just elected and has not committed anything yet")
	ErrChangePending = errors.New("another membership change is in progress")
	ErrRetiredID     = errors.New("this ID was removed before; add the server under a new ID")
	ErrLastMember    = errors.New("cannot remove the last member")
	ErrNoMajority    = errors.New("the remaining members would have no reachable majority")
)

// snapshotRetry is how many election timeouts a leader waits for an answer to
// a snapshot, which may be large, before it sends the whole state again.
const snapshotRetry = 10

// joinPatience is how many election timeouts a joining server may go without
// storing anything new before the leader gives up on adding it.
const joinPatience = 30

// AddMember starts adding a server. The leader first copies its log to the
// server without counting it, because a new voter with an empty log would
// only make commits slower to reach a majority (§4.2.1). It proposes the new
// membership once the server is within one message of the end of the log.
// Adding a server that is already a member with the same address does nothing.
func (n *Node) AddMember(m Member) error {
	switch {
	case n.state != Leader:
		return ErrNotLeader
	case slices.Contains(n.config.Members, m), n.joining != nil && *n.joining == m:
		return nil
	case slices.Contains(n.config.Removed, m.ID):
		return ErrRetiredID
	}
	if err := n.mayChange(); err != nil {
		return err
	}
	if n.config.Has(m.ID) {
		return errors.New("a member with this ID and another address exists")
	}
	n.joining, n.joinIdle = &m, 0
	n.track(m.ID)
	n.sendAppend(m.ID)
	return nil
}

// RemoveMember proposes the membership without the given server. A leader may
// remove itself: it keeps leading until the change commits, without counting
// its own copy, and then steps down (§4.2.2).
func (n *Node) RemoveMember(id int) error {
	switch {
	case n.state != Leader:
		return ErrNotLeader
	case !n.config.Has(id):
		return nil
	}
	if err := n.mayChange(); err != nil {
		return err
	}
	if len(n.config.Members) == 1 {
		return ErrLastMember
	}
	next := Membership{
		Members: slices.DeleteFunc(slices.Clone(n.config.Members), func(m Member) bool { return m.ID == id }),
		Removed: append(slices.Clone(n.config.Removed), id),
	}
	if !next.majority(func(id int) bool { return n.active[id] || n.wasActive[id] }) {
		return ErrNoMajority
	}
	n.propose(Entry{Config: &next})
	return nil
}

// Members returns the latest membership in this node's log and whether it is
// known to be committed.
func (n *Node) Members() (m Membership, committed bool) { return n.config, n.configIndex <= n.commit }

// Joining returns the server being brought up to date, if any.
func (n *Node) Joining() (Member, bool) {
	if n.joining == nil {
		return Member{}, false
	}
	return *n.joining, true
}

// mayChange returns why no new membership may be proposed now, if so. Two memberships
// that differ by one server always share a majority member, but two pending
// changes, or one left over from an earlier leader, could each reach a
// majority without the other's. Every leader starts its term by appending the
// current membership, so waiting for the latest one to commit rules out both.
// Right after an election that wait is short and nobody's change is the cause,
// so it has an error of its own.
func (n *Node) mayChange() error {
	switch {
	case n.commit < n.termStart:
		return ErrNewLeader
	case n.joining != nil || n.configIndex > n.commit:
		return ErrChangePending
	}
	return nil
}

// admit proposes the membership with the joining server in it once that
// server's log is within one message of the leader's.
func (n *Node) admit() {
	m := *n.joining
	if n.match[m.ID]+maxEntriesPerMsg < n.lastIndex() {
		return
	}
	n.joining = nil
	next := Membership{Members: append(slices.Clone(n.config.Members), m), Removed: n.config.Removed}
	slices.SortFunc(next.Members, func(a, b Member) int { return a.ID - b.ID })
	n.propose(Entry{Config: &next})
}

// track starts replicating to a server the leader knows nothing about.
func (n *Node) track(id int) {
	n.next[id] = n.lastIndex() + 1
	n.match[id] = 0
	n.acked[id] = 0
	delete(n.snapSent, id)
}

// setConfig adopts the membership in the log entry at index. A server that
// was removed must be forgotten: its old match index proves nothing.
func (n *Node) setConfig(c Membership, index uint64) {
	if n.state == Leader {
		for _, m := range n.config.Members {
			if !c.Has(m.ID) {
				delete(n.match, m.ID)
				delete(n.acked, m.ID)
			}
		}
	}
	n.config, n.configIndex = c, index
}

// configAt returns the membership in force at index, and where it was set.
func (n *Node) configAt(index uint64) (Membership, uint64) {
	for i := index; i > n.firstIndex(); i-- {
		if c := n.log[i-n.firstIndex()].Config; c != nil {
			return *c, i
		}
	}
	if len(n.snapshot.Config.Members) > 0 {
		return n.snapshot.Config, n.firstIndex()
	}
	return Membership{Members: n.cfg.Members}, 0
}

// electable reports whether this node may start an election: it is a member,
// or its removal has not committed, in which case the others may still need
// it to find a leader (§4.2.2).
func (n *Node) electable() bool {
	return n.config.Has(n.cfg.ID) || len(n.config.Members) > 0 && n.configIndex > n.commit
}

// majority reports whether f holds for more than half of the members. It
// never holds for an empty membership, so a server that has not been told
// about a cluster yet cannot elect itself.
func (c Membership) majority(f func(id int) bool) bool {
	count := 0
	for _, m := range c.Members {
		if f(m.ID) {
			count++
		}
	}
	return count > len(c.Members)/2
}

// reached returns the highest value that a majority of the members have
// reached according to by.
func (c Membership) reached(by map[int]uint64) uint64 {
	if len(c.Members) == 0 {
		return 0
	}
	values := make([]uint64, 0, len(c.Members))
	for _, m := range c.Members {
		values = append(values, by[m.ID])
	}
	slices.Sort(values)
	return values[(len(values)-1)/2]
}
