package sim

import (
	"fmt"

	"github.com/QuangNg14/quorum-kv/kv"
)

const (
	attemptTimeout = 200  // ms before a client tries another node
	opTimeout      = 1500 // ms before a client gives up on an operation
)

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
	session  uint64
	keys     int
	seq      uint64
	op       kv.Op
	call     int64
	pending  bool
	attempt  int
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
			session:  c.rng.Uint64(),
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
	cl.seq++
	key := fmt.Sprintf("k%d", c.rng.IntN(cl.keys))
	op := kv.Op{Key: key, Client: cl.session, Seq: cl.seq}
	switch r := c.rng.IntN(10); {
	case r < 4:
		op.Kind = kv.Get
	case r < 8:
		op.Kind = kv.Put
		op.Value = fmt.Sprintf("c%d-%d", cl.idx, cl.seq)
	default:
		op.Kind = kv.CAS
		op.Expect = cl.lastSeen[key]
		op.Value = fmt.Sprintf("c%d-%d", cl.idx, cl.seq)
	}
	cl.op, cl.call, cl.pending = op, c.now, true
	seq := cl.seq
	c.after(opTimeout, func() {
		if cl.pending && cl.seq == seq {
			cl.finish(Record{Unknown: true})
		}
	})
	cl.send()
}

func (cl *client) send() {
	c := cl.c
	cl.attempt++
	seq, attempt, op := cl.seq, cl.attempt, cl.op
	nd := c.nodes[cl.target-1]
	c.clientNet(func() {
		if nd.r == nil {
			return
		}
		rn := nd.rn
		nd.r.Submit(op, func(res kv.Result, err error) {
			leader := rn.Leader()
			c.clientNet(func() { cl.reply(seq, attempt, res, err, leader) })
		})
		c.flush(nd)
	})
	c.after(attemptTimeout, func() {
		if cl.pending && cl.seq == seq && cl.attempt == attempt {
			cl.retry(0)
		}
	})
}

func (cl *client) reply(seq uint64, attempt int, res kv.Result, err error, leader int) {
	if !cl.pending || seq != cl.seq {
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
	seq := cl.seq
	c.after(1+c.rng.Int64N(10), func() {
		if cl.pending && cl.seq == seq {
			cl.send()
		}
	})
}

func (cl *client) finish(r Record) {
	c := cl.c
	r.Client, r.Op, r.Call = cl.idx, cl.op, cl.call
	c.history = append(c.history, r)
	cl.pending = false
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
