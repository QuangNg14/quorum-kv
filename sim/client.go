package sim

import (
	"errors"
	"fmt"

	"github.com/QuangNg14/quorum-kv/kv"
)

const (
	// Shorter than an election, so that writers reach a new leader while the
	// one it replaced may still think that it leads.
	attemptTimeout = 60   // ms before a client tries another node
	opTimeout      = 1500 // ms before a client gives up on an operation
)

var errRefused = errors.New("nothing is listening")

// Record is one client operation in a history.
type Record struct {
	Client int
	Op     kv.Op
	Call   int64
	Return int64
	Result kv.Result
	// Unknown means the client gave up before a reply arrived, so the
	// operation may or may not have taken effect; Return is meaningless.
	Unknown bool
}

// client issues one operation at a time over the simulated network,
// retrying across nodes with the same sequence number until it gets a
// reply or the operation times out.
type client struct {
	c        *Cluster
	idx      int
	session  uint64 // 0 until registered
	keys     int
	seq      uint64 // of the current session
	op       kv.Op
	id       int // counts operations, to recognize late replies and timers
	call     int64
	pending  bool
	attempt  int
	tries    int // attempts at the current operation
	target   int
	lastSeen map[string]string // latest value observed per key, used as CAS Expect
}

// AddClients starts n clients issuing random Get, Put and CAS operations on
// keys distinct keys.
func (c *Cluster) AddClients(n, keys int) {
	for range n {
		cl := &client{
			c:        c,
			idx:      len(c.clients),
			keys:     keys,
			target:   1 + c.rng.IntN(len(c.nodes)),
			lastSeen: map[string]string{},
		}
		c.clients = append(c.clients, cl)
		c.after(c.rng.Int64N(10), cl.next)
	}
}

// StopClients stops clients from starting new operations.
func (c *Cluster) StopClients() { c.clientsStopped = true }

// ClientsIdle reports whether no client has an operation outstanding.
func (c *Cluster) ClientsIdle() bool {
	for _, cl := range c.clients {
		if cl.pending {
			return false
		}
	}
	return true
}

func (c *Cluster) History() []Record { return c.history }

func (cl *client) next() {
	c := cl.c
	if c.clientsStopped {
		return
	}
	cl.id++
	key := fmt.Sprintf("k%d", c.rng.IntN(cl.keys))
	op := kv.Op{Key: key}
	switch r := c.rng.IntN(10); {
	// The first client only reads. One that also writes gets stuck on a
	// leader that was cut off, and so cannot catch it serving old values.
	case r < 4 || cl.idx == 0:
		op.Kind = kv.Get
	case cl.session == 0:
		op = kv.Op{Kind: kv.Register}
	case r < 8:
		op.Kind = kv.Put
		op.Value = fmt.Sprintf("c%d-%d", cl.idx, cl.id)
	default:
		op.Kind = kv.CAS
		op.Expect = cl.lastSeen[key]
		op.Value = fmt.Sprintf("c%d-%d", cl.idx, cl.id)
	}
	if op.Value != "" {
		cl.seq++
		op.Client, op.Seq = cl.session, cl.seq
	}
	cl.op, cl.call, cl.pending, cl.tries = op, c.now, true, 0
	id := cl.id
	c.after(opTimeout, func() {
		if cl.pending && cl.id == id {
			cl.finish(Record{Unknown: true})
		}
	})
	cl.send()
}

func (cl *client) send() {
	c := cl.c
	cl.attempt++
	cl.tries++
	id, attempt, op := cl.id, cl.attempt, cl.op
	nd := c.nodes[cl.target-1]
	c.clientNet(func() {
		if nd.r == nil { // connection refused
			c.clientNet(func() { cl.reply(id, attempt, kv.Result{}, errRefused, 0) })
			return
		}
		rn := nd.rn
		nd.r.Submit(op, func(res kv.Result, err error) {
			leader := rn.Leader()
			c.clientNet(func() { cl.reply(id, attempt, res, err, leader) })
		})
		c.flush(nd)
	})
	c.after(attemptTimeout, func() {
		if cl.pending && cl.id == id && cl.attempt == attempt {
			cl.retry(0)
		}
	})
}

func (cl *client) reply(id, attempt int, res kv.Result, err error, leader int) {
	if !cl.pending || id != cl.id {
		return
	}
	if errors.Is(err, kv.ErrSessionExpired) {
		cl.c.Stats.SessionsExpired++
		cl.session = 0
		if cl.tries > 1 { // an earlier attempt may have been applied
			cl.finish(Record{Unknown: true})
			return
		}
		// Never applied, so it is left out of the history. If that were
		// wrong, a read would return a value that nothing explains.
		cl.pending = false
		cl.c.after(1, cl.next)
		return
	}
	if err != nil {
		if attempt == cl.attempt {
			cl.retry(leader)
		}
		return
	}
	cl.finish(Record{Return: cl.c.now, Result: res})
}

// retry resends the current operation to the hinted leader, or to a random
// node if there is no hint.
func (cl *client) retry(leader int) {
	c := cl.c
	if leader == 0 || leader == cl.target {
		leader = 1 + c.rng.IntN(len(c.nodes))
	}
	cl.target = leader
	id := cl.id
	c.after(1+c.rng.Int64N(10), func() {
		if cl.pending && cl.id == id {
			cl.send()
		}
	})
}

func (cl *client) finish(r Record) {
	c := cl.c
	r.Client, r.Op, r.Call = cl.idx, cl.op, cl.call
	cl.pending = false
	if cl.op.Kind == kv.Register {
		cl.session, cl.seq = r.Result.Client, 0
		c.after(1, cl.next)
		return
	}
	c.history = append(c.history, r)
	if !r.Unknown {
		switch {
		case cl.op.Kind == kv.Get:
			cl.lastSeen[cl.op.Key] = r.Result.Value
		case cl.op.Kind == kv.Put || r.Result.OK:
			cl.lastSeen[cl.op.Key] = cl.op.Value
		}
	}
	c.after(c.rng.Int64N(10), cl.next)
}

// clientNet carries a client request or reply. Clients reach every node,
// but messages are delayed and, under faults, sometimes lost.
func (c *Cluster) clientNet(fn func()) {
	if c.Faults && c.rng.Float64() < 0.05 {
		return
	}
	c.after(1+c.rng.Int64N(10), fn)
}
