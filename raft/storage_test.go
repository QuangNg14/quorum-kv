package raft

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

func openStorage(t *testing.T, d Disk) *Storage {
	t.Helper()
	st, err := OpenStorage(d)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestStorageRecoversState(t *testing.T) {
	d := NewMemDisk()
	st := openStorage(t, d)
	st.SetHardState(HardState{Term: 1, Vote: 2})
	st.Append([]Entry{{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 1, Data: []byte("b")}, {Index: 3, Term: 1, Data: []byte("c")}})
	st.TruncateFrom(2)
	st.SetHardState(HardState{Term: 2, Vote: 0})
	st.Append([]Entry{{Index: 2, Term: 2, Data: []byte("d")}})
	if err := st.Sync(); err != nil {
		t.Fatal(err)
	}

	hs, _, entries := openStorage(t, d).State()
	if hs != (HardState{Term: 2}) {
		t.Fatalf("hard state = %+v", hs)
	}
	if len(entries) != 2 || string(entries[0].Data) != "a" || string(entries[1].Data) != "d" || entries[1].Term != 2 {
		t.Fatalf("entries = %+v", entries)
	}
}

// TestStorageDiscardsTornTail cuts the log at every byte offset inside its
// last batch and corrupts every byte of it, checking that recovery keeps
// exactly the earlier entries and that new appends follow them.
func TestStorageDiscardsTornTail(t *testing.T) {
	d := NewMemDisk()
	st := openStorage(t, d)
	st.Append([]Entry{{Index: 1, Term: 1, Data: []byte("first")}})
	st.Sync()
	good := len(d.files[walFile].data)
	st.Append([]Entry{{Index: 2, Term: 1, Data: []byte("second")}})
	st.Sync()
	full := d.files[walFile].data

	check := func(name string, wal []byte) {
		d := NewMemDisk()
		d.Append(walFile, wal)
		d.Sync(walFile)
		st := openStorage(t, d)
		if _, _, entries := st.State(); len(entries) != 1 {
			t.Fatalf("%s: recovered %d entries, want 1", name, len(entries))
		}
		if len(d.files[walFile].data) > good+17 { // what may be left is the batch's own recSynced
			t.Fatalf("%s: log not truncated to the last good record", name)
		}
		st.Append([]Entry{{Index: 2, Term: 2, Data: []byte("again")}})
		st.Sync()
		if _, _, entries := openStorage(t, d).State(); len(entries) != 2 || entries[1].Term != 2 {
			t.Fatalf("%s: append after recovery lost: %+v", name, entries)
		}
	}
	for cut := good; cut < len(full); cut++ {
		check("cut", full[:cut])
	}
	for i := good; i < len(full); i++ {
		wal := slices.Clone(full)
		wal[i] ^= 0xff
		check("corrupt", wal)
	}
}

// TestStorageReportsLostData damages every byte that was durable before the
// last batch was written, and checks that the node refuses to start instead
// of quietly coming back without entries it may have acknowledged.
func TestStorageReportsLostData(t *testing.T) {
	d := NewMemDisk()
	st := openStorage(t, d)
	st.SetHardState(HardState{Term: 1, Vote: 2})
	st.Append([]Entry{{Index: 1, Term: 1, Data: []byte("first")}})
	st.Sync()
	st.Append([]Entry{{Index: 2, Term: 1, Config: &Membership{Members: []Member{{ID: 1, Addr: "a"}}}}})
	st.Sync()
	durable := len(d.files[walFile].data)
	st.Append([]Entry{{Index: 3, Term: 1, Data: []byte("last")}})
	st.Sync()
	full := d.files[walFile].data
	for i := range durable {
		for _, mask := range []byte{0x01, 0x80, 0xff} {
			wal := slices.Clone(full)
			wal[i] ^= mask
			d := NewMemDisk()
			d.Append(walFile, wal)
			d.Sync(walFile)
			if _, err := OpenStorage(d); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("byte %d xor %#x: %v, want ErrCorrupt", i, mask, err)
			}
			if !slices.Equal(d.files[walFile].data, wal) {
				t.Fatalf("byte %d xor %#x: the damaged log was changed", i, mask)
			}
		}
	}

	snap := encodeSnapshot(Snapshot{Index: 3, Term: 1, Config: Membership{Members: []Member{{ID: 1}}}, Data: []byte("state")})
	for i := range snap {
		bad := slices.Clone(snap)
		bad[i] ^= 0x01
		d := NewMemDisk()
		d.WriteFile(snapFile, bad)
		if _, err := OpenStorage(d); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("snapshot byte %d: %v, want ErrCorrupt", i, err)
		}
	}
}

// TestMemDiskCrashKeepsSyncedData checks the simulated disk's crash model.
func TestMemDiskCrashKeepsSyncedData(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 100 {
		d := NewMemDisk()
		d.Append("f", []byte("synced"))
		d.Sync("f")
		d.Append("f", []byte("unsynced"))
		d.Crash(r)
		b, _ := d.ReadFile("f")
		if len(b) < len("synced") || string(b[:6]) != "synced" {
			t.Fatalf("crash lost synced data: %q", b)
		}
	}
}

// TestStorageCrashBetweenSnapshotAndLogRewrite recovers from a crash after
// SaveSnapshot wrote the snapshot but before it rewrote the log.
func TestStorageCrashBetweenSnapshotAndLogRewrite(t *testing.T) {
	log := []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}, {Index: 4, Term: 2}}
	tests := []struct {
		snap Snapshot
		want int // entries kept after the snapshot
	}{
		{Snapshot{Index: 3, Term: 2}, 1}, // the old log holds the snapshot's last entry
		{Snapshot{Index: 3, Term: 3}, 0}, // the old log conflicts with the snapshot
		{Snapshot{Index: 6, Term: 3}, 0}, // the snapshot is past the old log
	}
	for _, tc := range tests {
		d := NewMemDisk()
		st := openStorage(t, d)
		st.Append(log)
		st.Sync()
		d.WriteFile(snapFile, encodeSnapshot(tc.snap))

		_, snap, entries := openStorage(t, d).State()
		if snap.Index != tc.snap.Index || len(entries) != tc.want {
			t.Fatalf("snapshot %+v: recovered snapshot index %d and %d entries, want %d", tc.snap, snap.Index, len(entries), tc.want)
		}
		if tc.want > 0 && entries[0].Index != tc.snap.Index+1 {
			t.Fatalf("snapshot %+v: first entry %d", tc.snap, entries[0].Index)
		}
	}
}
