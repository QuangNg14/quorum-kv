// Package kv is a replicated key-value state machine on top of package raft.
package kv

import (
	"encoding/json"
	"fmt"
)

const (
	Get = "get"
	Put = "put"
	CAS = "cas" // set Key to Value if its current value is Expect
)

// Op is a client request. Client and Seq identify it: a client sends one
// request at a time with increasing Seq, and retries reuse the same Seq.
type Op struct {
	Kind   string `json:"kind"`
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Expect string `json:"expect,omitempty"` // "" matches a missing key
	Client uint64 `json:"client"`
	Seq    uint64 `json:"seq"`
}

type Result struct {
	Value string `json:"value,omitempty"` // Get: current value, "" if missing
	OK    bool   `json:"ok"`              // CAS: whether the value was swapped
}

// Machine is the deterministic state machine every replica applies the
// committed log to.
type Machine struct {
	data map[string]string
	// sessions holds each client's latest applied request, so a retry of a
	// request that already took effect returns its result instead of
	// running again.
	sessions map[uint64]session
}

type session struct {
	Seq    uint64
	Result Result
}

func NewMachine() *Machine {
	return &Machine{data: map[string]string{}, sessions: map[uint64]session{}}
}

func (m *Machine) Apply(op Op) Result {
	if s, ok := m.sessions[op.Client]; ok && op.Seq <= s.Seq {
		return s.Result
	}
	var r Result
	switch op.Kind {
	case Get:
		r.Value = m.data[op.Key]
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
	m.sessions[op.Client] = session{Seq: op.Seq, Result: r}
	return r
}

type machineState struct {
	Data     map[string]string  `json:"data"`
	Sessions map[uint64]session `json:"sessions"`
}

func (m *Machine) Snapshot() []byte {
	b, err := json.Marshal(machineState{Data: m.data, Sessions: m.sessions})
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
	m.data, m.sessions = s.Data, s.Sessions
	return nil
}
