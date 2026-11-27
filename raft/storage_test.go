package raft

import (
	"math/rand/v2"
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
	st.Append([]Entry{{1, 1, []byte("a")}, {2, 1, []byte("b")}, {3, 1, []byte("c")}})
	st.TruncateFrom(2)
	st.SetHardState(HardState{Term: 2, Vote: 0})
	st.Append([]Entry{{2, 2, []byte("d")}})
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
// last record and corrupts every byte of it, checking that recovery keeps
// exactly the earlier records and that new appends follow them.
func TestStorageDiscardsTornTail(t *testing.T) {
	d := NewMemDisk()
	st := openStorage(t, d)
	st.Append([]Entry{{1, 1, []byte("first")}})
	st.Sync()
	good := len(d.files[walFile].data)
	st.Append([]Entry{{2, 1, []byte("second")}})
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
		if len(d.files[walFile].data) != good {
			t.Fatalf("%s: log not truncated to the last good record", name)
		}
		st.Append([]Entry{{2, 2, []byte("again")}})
		st.Sync()
		if _, _, entries := openStorage(t, d).State(); len(entries) != 2 || entries[1].Term != 2 {
			t.Fatalf("%s: append after recovery lost: %+v", name, entries)
		}
	}
	for cut := good; cut < len(full); cut++ {
		check("cut", full[:cut])
	}
	for i := good; i < len(full); i++ {
		wal := append([]byte(nil), full...)
		wal[i] ^= 0xff
		check("corrupt", wal)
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
	log := []Entry{{1, 1, nil}, {2, 1, nil}, {3, 2, nil}, {4, 2, nil}}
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
