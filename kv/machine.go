// Package kv is a replicated key-value state machine on top of package raft.
package kv

import (
	"container/list"
	"encoding/json"
	"errors"
	"fmt"
)

const (
	Get      = "get"
	Put      = "put"
	CAS      = "cas"      // set Key to Value if its current value is Expect
	Register = "register" // start a session; the result's Client is its ID
)

// Op is a client request. Client is a session ID that Register returned, and
// Seq numbers the session's writes: it sends one at a time with increasing
// Seq, and a retry reuses the same Seq so that it takes effect at most once.
// A write with Client 0 has no session, so a retry of it may apply twice.
// Reads need neither.
type Op struct {
	Kind   string `json:"kind"`
	Key    string `json:"key,omitempty"`
	Value  string `json:"value,omitempty"`
	Expect string `json:"expect,omitempty"` // "" matches a missing key
	Client uint64 `json:"client,omitempty"`
	Seq    uint64 `json:"seq,omitempty"`
}

type Result struct {
	Value  string `json:"value,omitempty"`  // Get: current value, "" if missing
	OK     bool   `json:"ok"`               // CAS: whether the value was swapped
	Client uint64 `json:"client,omitempty"` // Register: the new session's ID
}

// ErrSessionExpired means the write was not applied because its session was
// dropped. If the write was tried before, an earlier try may have taken
// effect: the record that would tell went with the session.
var ErrSessionExpired = errors.New("session expired")

// MaxSessions is how many sessions a server keeps before it drops the one
// that has been idle longest. Every replica must drop the same session at the
// same log entry, so all servers of a cluster must agree on this number.
const MaxSessions = 100_000

// Machine is the deterministic state machine every replica applies the
// committed log to.
type Machine struct {
	data map[string]string
	// sessions holds each session's latest applied write, so a retry of a
	// write that already took effect returns its result instead of running
	// again. idle lists the same sessions, longest idle first.
	sessions    map[uint64]*list.Element
	idle        *list.List
	maxSessions int
}

type session struct {
	ID     uint64
	Seq    uint64
	Result Result
}

func NewMachine(maxSessions int) *Machine {
	return &Machine{data: map[string]string{}, sessions: map[uint64]*list.Element{}, idle: list.New(), maxSessions: maxSessions}
}

// Read returns the current value of key, or "" if it is missing.
func (m *Machine) Read(key string) Result { return Result{Value: m.data[key], OK: true} }

// Apply runs the write in the log entry at index. The index names a new
// session, which makes session IDs unique without any coordination.
func (m *Machine) Apply(index uint64, op Op) (Result, error) {
	if op.Kind == Register {
		if len(m.sessions) >= m.maxSessions {
			oldest := m.idle.Front()
			delete(m.sessions, oldest.Value.(*session).ID)
			m.idle.Remove(oldest)
		}
		m.sessions[index] = m.idle.PushBack(&session{ID: index})
		return Result{OK: true, Client: index}, nil
	}
	if op.Client == 0 {
		return m.write(op), nil
	}
	e, ok := m.sessions[op.Client]
	if !ok {
		return Result{}, ErrSessionExpired
	}
	s := e.Value.(*session)
	m.idle.MoveToBack(e)
	if op.Seq > s.Seq {
		s.Seq, s.Result = op.Seq, m.write(op)
	}
	return s.Result, nil
}

func (m *Machine) write(op Op) Result {
	var r Result
	switch op.Kind {
	case Put:
		m.data[op.Key] = op.Value
		r.OK = true
	case CAS:
		if m.data[op.Key] == op.Expect {
			m.data[op.Key] = op.Value
			r.OK = true
		}
	default:
		panic(fmt.Sprintf("kv: unknown op kind %q", op.Kind))
	}
	return r
}

type machineState struct {
	Data     map[string]string `json:"data"`
	Sessions []*session        `json:"sessions"` // longest idle first
}

func (m *Machine) Snapshot() []byte {
	state := machineState{Data: m.data, Sessions: make([]*session, 0, m.idle.Len())}
	for e := m.idle.Front(); e != nil; e = e.Next() {
		state.Sessions = append(state.Sessions, e.Value.(*session))
	}
	b, err := json.Marshal(state)
	if err != nil {
		panic(err)
	}
	return b
}

func (m *Machine) Restore(b []byte) error {
	var s machineState
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	m.data, m.sessions, m.idle = s.Data, map[uint64]*list.Element{}, list.New()
	for _, one := range s.Sessions {
		m.sessions[one.ID] = m.idle.PushBack(one)
	}
	return nil
}
