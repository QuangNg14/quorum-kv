package kv

import "testing"

func TestMachineAppliesRetryOnce(t *testing.T) {
	m := NewMachine()
	m.Apply(Op{Kind: Put, Key: "k", Value: "a", Client: 1, Seq: 1})
	m.Apply(Op{Kind: Put, Key: "k", Value: "b", Client: 2, Seq: 1})
	// Client 1's first put is retried after client 2's put took effect.
	m.Apply(Op{Kind: Put, Key: "k", Value: "a", Client: 1, Seq: 1})
	if got := m.Apply(Op{Kind: Get, Key: "k", Client: 3, Seq: 1}).Value; got != "b" {
		t.Fatalf("value = %q, want %q", got, "b")
	}
}

func TestMachineCAS(t *testing.T) {
	m := NewMachine()
	ok := func(op Op) bool { return m.Apply(op).OK }
	if !ok(Op{Kind: CAS, Key: "k", Expect: "", Value: "a", Client: 1, Seq: 1}) {
		t.Fatal("CAS on a missing key with Expect \"\" failed")
	}
	if ok(Op{Kind: CAS, Key: "k", Expect: "x", Value: "b", Client: 1, Seq: 2}) {
		t.Fatal("CAS with a wrong Expect succeeded")
	}
	// A retried CAS returns its original result even though the state changed.
	if !ok(Op{Kind: CAS, Key: "k", Expect: "a", Value: "c", Client: 2, Seq: 1}) ||
		!ok(Op{Kind: CAS, Key: "k", Expect: "a", Value: "c", Client: 2, Seq: 1}) {
		t.Fatal("CAS or its retry failed")
	}
	if got := m.Apply(Op{Kind: Get, Key: "k", Client: 3, Seq: 1}).Value; got != "c" {
		t.Fatalf("value = %q, want %q", got, "c")
	}
}

// TestMachineIgnoresStaleSequence covers a request that timed out at its
// client and reaches the log only after the client's next request was
// applied. It must have no effect.
func TestMachineIgnoresStaleSequence(t *testing.T) {
	m := NewMachine()
	m.Apply(Op{Kind: Put, Key: "k", Value: "new", Client: 1, Seq: 2})
	m.Apply(Op{Kind: Put, Key: "k", Value: "old", Client: 1, Seq: 1})
	m.Apply(Op{Kind: CAS, Key: "k", Expect: "new", Value: "old", Client: 1, Seq: 1})
	if got := m.Apply(Op{Kind: Get, Key: "k", Client: 2, Seq: 1}).Value; got != "new" {
		t.Fatalf("value = %q, want %q", got, "new")
	}
}
