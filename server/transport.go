package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/gob"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/QuangNg14/quorum-kv/raft"
)

// envelope is what travels between nodes. The sender's addresses let a node
// answer a server that its own membership does not list yet, such as a leader
// that was added recently, and tell clients where to find the leader. Node IDs
// repeat from one cluster to the next, so only the cluster's name shows that a
// reused address or a wrong configuration has brought two together. Without
// it, a leader would count a copy that another cluster's node made.
type envelope struct {
	Cluster   string
	Addr      string // where to send Raft messages for Msg.From
	ClientURL string
	Msg       raft.Message
}

// Transport carries Raft messages between nodes over TCP, gob-encoded, on
// one outbound connection per peer. It drops a message it cannot deliver
// promptly; Raft retransmits. Only the server loop calls its methods, except
// Serve and Block.
type Transport struct {
	self    envelope // everything but Msg
	in      chan<- envelope
	peers   map[int]*peer
	tls     *tls.Config // nil means plaintext
	log     *slog.Logger
	dropped *prometheus.CounterVec // by peer ID
	foreign prometheus.Counter     // messages from other clusters

	mu      sync.Mutex
	blocked map[int]bool
}

type peer struct {
	id   int
	addr string
	out  chan envelope
	gone chan struct{} // closed when the peer is forgotten or moves
}

// NewTransport returns a transport that sends as self and delivers received
// messages to in.
func NewTransport(self envelope, in chan<- envelope, conf *tls.Config, log *slog.Logger, dropped *prometheus.CounterVec, foreign prometheus.Counter) *Transport {
	return &Transport{self: self, in: in, peers: map[int]*peer{}, tls: conf, log: log, dropped: dropped, foreign: foreign, blocked: map[int]bool{}}
}

// Reach sets where to send messages for a peer.
func (t *Transport) Reach(id int, addr string) {
	if p, ok := t.peers[id]; ok {
		if p.addr == addr {
			return
		}
		close(p.gone)
	}
	p := &peer{id: id, addr: addr, out: make(chan envelope, 4096), gone: make(chan struct{})}
	t.peers[id] = p
	t.dropped.WithLabelValues(strconv.Itoa(id)) // export 0 before the first drop
	go t.sendLoop(p)
}

// Knows reports whether the transport has an address for a peer.
func (t *Transport) Knows(id int) bool { return t.peers[id] != nil }

// Forget drops every peer that keep rejects.
func (t *Transport) Forget(keep func(id int) bool) {
	for id, p := range t.peers {
		if !keep(id) {
			close(p.gone)
			delete(t.peers, id)
			t.dropped.DeleteLabelValues(strconv.Itoa(id))
		}
	}
}

// Send queues messages for delivery without blocking.
func (t *Transport) Send(msgs []raft.Message) {
	for _, m := range msgs {
		p := t.peers[m.To]
		if p == nil || t.isBlocked(m.To) {
			continue
		}
		e := t.self
		e.Msg = m
		select {
		case p.out <- e:
		default:
			t.dropped.WithLabelValues(strconv.Itoa(m.To)).Inc()
		}
	}
}

// Block drops all traffic to and from the given peers, simulating a network
// partition, until the next call to Block.
func (t *Transport) Block(ids []int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.blocked)
	for _, id := range ids {
		t.blocked[id] = true
	}
}

func (t *Transport) isBlocked(id int) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.blocked[id]
}

// Serve accepts connections from peers until ln is closed.
func (t *Transport) Serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go t.receive(conn)
	}
}

func (t *Transport) receive(conn net.Conn) {
	defer conn.Close()
	dec := gob.NewDecoder(bufio.NewReader(conn))
	warned := false
	for {
		var e envelope
		if err := dec.Decode(&e); err != nil {
			return
		}
		if e.Cluster != t.self.Cluster {
			// Closing the connection instead would only make the sender dial again.
			t.foreign.Inc()
			if !warned {
				t.log.Warn("ignoring messages from another cluster", "its_name", e.Cluster, "its_node", e.Msg.From, "addr", e.Addr)
				warned = true
			}
			continue
		}
		if !t.isBlocked(e.Msg.From) {
			t.in <- e
		}
	}
}

// sendLoop dials only when there is something to send, so a server that was
// removed and switched off is not dialed forever.
func (t *Transport) sendLoop(p *peer) {
	down := false // log each outage once, not on every retry
	for {
		var first envelope
		select {
		case <-p.gone:
			return
		case first = <-p.out:
		}
		conn, err := t.dial(p.addr)
		if err != nil {
			if !down {
				t.log.Warn("cannot reach peer", "peer", p.id, "addr", p.addr, "err", err)
				down = true
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if down {
			t.log.Info("peer reachable again", "peer", p.id)
			down = false
		}
		// Peers never write on this connection, so a read returns only when it
		// is dead. Without this, a peer replaced at a new address keeps
		// receiving nothing: writes to the old one still fill the send buffer.
		go func() {
			io.Copy(io.Discard, conn)
			conn.Close()
		}()
		if err := p.writeAll(conn, first); err != nil {
			t.log.Warn("lost connection to peer", "peer", p.id, "err", err)
		}
		conn.Close()
	}
}

// deadPeerTimeout bounds dialing, and on Linux how long sent data may stay
// unacknowledged before the kernel closes the connection.
const deadPeerTimeout = time.Second

func (t *Transport) dial(addr string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), deadPeerTimeout)
	defer cancel()
	d := &net.Dialer{Control: limitUnacked}
	if t.tls == nil {
		return d.DialContext(ctx, "tcp", addr)
	}
	return (&tls.Dialer{NetDialer: d, Config: t.tls}).DialContext(ctx, "tcp", addr)
}

// writeAll encodes first and then queued messages onto conn, flushing
// whenever the queue is empty so that bursts share a write. It returns nil
// once the peer is gone.
func (p *peer) writeAll(conn net.Conn, first envelope) error {
	w := bufio.NewWriter(conn)
	enc := gob.NewEncoder(w)
	for e := first; ; {
		if err := enc.Encode(e); err != nil {
			return err
		}
		if len(p.out) == 0 {
			if err := w.Flush(); err != nil {
				return err
			}
		}
		select {
		case <-p.gone:
			return nil
		case e = <-p.out:
		}
	}
}
