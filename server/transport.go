package server

import (
	"bufio"
	"encoding/gob"
	"log"
	"net"
	"sync"
	"time"

	"github.com/QuangNg14/quorum-kv/raft"
)

// Transport carries Raft messages between nodes over TCP, gob-encoded, on
// one outbound connection per peer. It drops a message it cannot deliver
// promptly; Raft retransmits.
type Transport struct {
	in  chan<- raft.Message
	out map[int]chan raft.Message

	mu      sync.Mutex
	blocked map[int]bool
}

// NewTransport starts sending to the peers in addrs (by node ID, excluding
// this node) and delivers received messages to in.
func NewTransport(addrs map[int]string, in chan<- raft.Message) *Transport {
	t := &Transport{in: in, out: map[int]chan raft.Message{}, blocked: map[int]bool{}}
	for id, addr := range addrs {
		ch := make(chan raft.Message, 4096)
		t.out[id] = ch
		go t.sendLoop(addr, ch)
	}
	return t
}

// Send queues messages for delivery without blocking.
func (t *Transport) Send(msgs []raft.Message) {
	for _, m := range msgs {
		if t.isBlocked(m.To) {
			continue
		}
		select {
		case t.out[m.To] <- m:
		default:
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
	for {
		var m raft.Message
		if err := dec.Decode(&m); err != nil {
			return
		}
		if !t.isBlocked(m.From) {
			t.in <- m
		}
	}
}

func (t *Transport) sendLoop(addr string, ch chan raft.Message) {
	for {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if err := writeAll(conn, ch); err != nil {
			log.Printf("transport: %s: %v", addr, err)
		}
		conn.Close()
	}
}

// writeAll encodes queued messages onto conn, flushing whenever the queue
// is empty so that bursts share a write.
func writeAll(conn net.Conn, ch chan raft.Message) error {
	w := bufio.NewWriter(conn)
	enc := gob.NewEncoder(w)
	for m := range ch {
		if err := enc.Encode(m); err != nil {
			return err
		}
		if len(ch) == 0 {
			if err := w.Flush(); err != nil {
				return err
			}
		}
	}
	return nil
}
