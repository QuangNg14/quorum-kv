package kv

import (
	"errors"
	"testing"
)

// log applies operations to a machine at consecutive log indexes.
type log struct {
	t     *testing.T
	m     *Machine
	index uint64
}

func newLog(t *testing.T, maxSessions int) *log { return &log{t: t, m: NewMachine(maxSessions)} }

func (l *log) apply(op Op) (Result, error) {
	l.index++
	return l.m.Apply(l.index, op)
}

func (l *log) must(op Op) Result {
	l.t.Helper()
	r, err := l.apply(op)
	if err != nil {
		l.t.Fatalf("%+v: %v", op, err)
	}
	return r
}

func (l *log) register() uint64 { return l.must(Op{Kind: Register}).Client }

func (l *log) want(key, value string) {
	l.t.Helper()
	if got := l.m.Read(key).Value; got != value {
		l.t.Fatalf("%s = %q, want %q", key, got, value)
	}
}

func TestMachineAppliesRetryOnce(t *testing.T) {
	l := newLog(t, 10)
	a, b := l.register(), l.register()
	l.must(Op{Kind: Put, Key: "k", Value: "a", Client: a, Seq: 1})
	l.must(Op{Kind: Put, Key: "k", Value: "b", Client: b, Seq: 1})
	// The first put is retried after the second took effect.
	l.must(Op{Kind: Put, Key: "k", Value: "a", Client: a, Seq: 1})
	l.want("k", "b")
}

func TestMachineCAS(t *testing.T) {
	l := newLog(t, 10)
	a, b := l.register(), l.register()
	if !l.must(Op{Kind: CAS, Key: "k", Expect: "", Value: "a", Client: a, Seq: 1}).OK {
		t.Fatal("CAS on a missing key with Expect \"\" failed")
	}
	if l.must(Op{Kind: CAS, Key: "k", Expect: "x", Value: "b", Client: a, Seq: 2}).OK {
		t.Fatal("CAS with a wrong Expect succeeded")
	}
	// A retried CAS returns its original result even though the state changed.
	for range 2 {
		if !l.must(Op{Kind: CAS, Key: "k", Expect: "a", Value: "c", Client: b, Seq: 1}).OK {
			t.Fatal("CAS or its retry failed")
		}
	}
	l.want("k", "c")
}

// TestMachineIgnoresStaleSequence covers a request that timed out at its
// client and reaches the log only after the client's next request was
// applied. It must have no effect.
func TestMachineIgnoresStaleSequence(t *testing.T) {
	l := newLog(t, 10)
	a := l.register()
	l.must(Op{Kind: Put, Key: "k", Value: "new", Client: a, Seq: 2})
	l.must(Op{Kind: Put, Key: "k", Value: "old", Client: a, Seq: 1})
	l.must(Op{Kind: CAS, Key: "k", Expect: "new", Value: "old", Client: a, Seq: 1})
	l.want("k", "new")
}

// TestWritesWithoutSessionAllApply covers a client that sends neither a
// session nor a sequence number. Its writes once looked like retries of each
// other, so every one after the first was acknowledged and dropped.
func TestWritesWithoutSessionAllApply(t *testing.T) {
	l := newLog(t, 10)
	l.must(Op{Kind: Put, Key: "k", Value: "1"})
	l.must(Op{Kind: Put, Key: "k", Value: "2"})
	l.want("k", "2")
}

// TestIdleSessionExpires checks that the session idle longest makes room for
// a new one, that its writes are refused rather than applied a second time,
// and that a replica restored from a snapshot drops the same sessions.
func TestIdleSessionExpires(t *testing.T) {
	l := newLog(t, 2)
	a, b := l.register(), l.register()
	l.must(Op{Kind: Put, Key: "k", Value: "b", Client: b, Seq: 1})
	l.must(Op{Kind: Put, Key: "k", Value: "a", Client: a, Seq: 1})

	restored := NewMachine(2)
	if err := restored.Restore(l.m.Snapshot()); err != nil {
		t.Fatal(err)
	}
	other := &log{t: t, m: restored, index: l.index}
	for _, l := range []*log{l, other} {
		l.register() // b has been idle longest
		if _, err := l.apply(Op{Kind: Put, Key: "k", Value: "b", Client: b, Seq: 1}); !errors.Is(err, ErrSessionExpired) {
			t.Fatalf("write from an expired session: %v, want ErrSessionExpired", err)
		}
		l.must(Op{Kind: Put, Key: "k", Value: "x", Client: a, Seq: 1}) // a retry
		l.want("k", "a")
	}
}
