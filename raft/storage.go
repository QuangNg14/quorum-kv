package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	walFile  = "wal"
	snapFile = "snapshot"
)

// WAL record types. Each record is [length uint32][crc32c uint32][payload],
// where payload[0] is the type and the checksum covers the payload.
const (
	recHardState byte = iota + 1 // term uint64, vote uint64
	recEntry                     // index uint64, term uint64, data
	recTruncate                  // index uint64: drop entries from index on
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Storage persists a node's hard state and log in an append-only write-ahead
// log of checksummed records, plus the latest snapshot in its own file.
// Writes are buffered until Sync, which writes them and fsyncs. The first
// error is sticky: after a failed write or fsync the durable state is
// unknown, so the node must stop rather than continue.
type Storage struct {
	disk Disk
	buf  []byte
	err  error

	hs      HardState
	snap    Snapshot
	entries []Entry
}

// OpenStorage recovers state from d. A record that is incomplete or fails
// its checksum is treated as a write torn by a crash: it and everything after
// it are discarded and the file is truncated before new records are added.
func OpenStorage(d Disk) (*Storage, error) {
	s := &Storage{disk: d}
	b, err := d.ReadFile(snapFile)
	if err != nil {
		return nil, err
	}
	if b != nil {
		if s.snap, err = decodeSnapshot(b); err != nil {
			return nil, err
		}
	}
	wal, err := d.ReadFile(walFile)
	if err != nil {
		return nil, err
	}
	off := 0
	for off < len(wal) {
		payload, n := readRecord(wal[off:])
		if n == 0 || !s.replay(payload) {
			break
		}
		off += n
	}
	if off < len(wal) {
		if err := d.Truncate(walFile, int64(off)); err != nil {
			return nil, err
		}
	}
	if err := s.trimToSnapshot(); err != nil {
		return nil, err
	}
	return s, nil
}

// State returns the recovered hard state, snapshot and the log entries that
// follow the snapshot.
func (s *Storage) State() (HardState, Snapshot, []Entry) {
	return s.hs, s.snap, s.entries
}

func (s *Storage) SetHardState(hs HardState) {
	p := make([]byte, 17)
	p[0] = recHardState
	binary.LittleEndian.PutUint64(p[1:], hs.Term)
	binary.LittleEndian.PutUint64(p[9:], uint64(hs.Vote))
	s.write(p)
}

func (s *Storage) Append(entries []Entry) {
	for _, e := range entries {
		p := make([]byte, 17+len(e.Data))
		p[0] = recEntry
		binary.LittleEndian.PutUint64(p[1:], e.Index)
		binary.LittleEndian.PutUint64(p[9:], e.Term)
		copy(p[17:], e.Data)
		s.write(p)
	}
}

func (s *Storage) TruncateFrom(index uint64) {
	p := make([]byte, 9)
	p[0] = recTruncate
	binary.LittleEndian.PutUint64(p[1:], index)
	s.write(p)
}

// SaveSnapshot durably replaces the snapshot, then rewrites the log to hold
// only hs and entries, which must be the entries that follow the snapshot.
// Records not yet synced are dropped, since the rewrite supersedes them.
func (s *Storage) SaveSnapshot(snap Snapshot, hs HardState, entries []Entry) {
	if s.err != nil {
		return
	}
	if err := s.disk.WriteFile(snapFile, encodeSnapshot(snap)); err != nil {
		s.err = err
		return
	}
	s.buf = s.buf[:0]
	s.SetHardState(hs)
	s.Append(entries)
	if err := s.disk.WriteFile(walFile, s.buf); err != nil {
		s.err = err
	}
	s.buf = s.buf[:0]
}

// Sync makes all earlier writes durable. It does nothing if there are none.
func (s *Storage) Sync() error {
	if s.err != nil || len(s.buf) == 0 {
		return s.err
	}
	if err := s.disk.Append(walFile, s.buf); err != nil {
		s.err = err
		return err
	}
	if err := s.disk.Sync(walFile); err != nil {
		s.err = err
		return err
	}
	s.buf = s.buf[:0]
	return nil
}

func (s *Storage) write(payload []byte) {
	var h [8]byte
	binary.LittleEndian.PutUint32(h[0:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(h[4:], crc32.Checksum(payload, crcTable))
	s.buf = append(append(s.buf, h[:]...), payload...)
}

// readRecord returns the payload of the record at the start of b and the
// record's length, or a length of 0 if b does not start with a valid record.
func readRecord(b []byte) ([]byte, int) {
	if len(b) < 8 {
		return nil, 0
	}
	size := binary.LittleEndian.Uint32(b[0:])
	sum := binary.LittleEndian.Uint32(b[4:])
	if size == 0 || uint64(size) > uint64(len(b)-8) {
		return nil, 0
	}
	p := b[8 : 8+size]
	if crc32.Checksum(p, crcTable) != sum {
		return nil, 0
	}
	return p, 8 + int(size)
}

// replay applies one record to the recovered state and reports whether the
// record was well formed.
func (s *Storage) replay(p []byte) bool {
	n := len(s.entries)
	switch {
	case p[0] == recHardState && len(p) == 17:
		s.hs = HardState{Term: binary.LittleEndian.Uint64(p[1:]), Vote: int(binary.LittleEndian.Uint64(p[9:]))}
	case p[0] == recEntry && len(p) >= 17:
		e := Entry{Index: binary.LittleEndian.Uint64(p[1:]), Term: binary.LittleEndian.Uint64(p[9:])}
		if len(p) > 17 {
			e.Data = p[17:]
		}
		if n > 0 && e.Index != s.entries[n-1].Index+1 {
			return false
		}
		s.entries = append(s.entries, e)
	case p[0] == recTruncate && len(p) == 9:
		i := binary.LittleEndian.Uint64(p[1:])
		if n > 0 && i > s.entries[n-1].Index+1 {
			return false
		}
		for len(s.entries) > 0 && s.entries[len(s.entries)-1].Index >= i {
			s.entries = s.entries[:len(s.entries)-1]
		}
	default:
		return false
	}
	return true
}

// trimToSnapshot drops recovered entries the snapshot covers. A crash
// between writing a snapshot and rewriting the log leaves the old log behind;
// as with InstallSnapshot, its entries after the snapshot are kept only if
// it holds the snapshot's last entry with the same term.
func (s *Storage) trimToSnapshot() error {
	es := s.entries
	if len(es) == 0 {
		return nil
	}
	first, last, i := es[0].Index, es[len(es)-1].Index, s.snap.Index
	switch {
	case i+1 == first:
	case i+1 < first:
		return fmt.Errorf("raft: log starts at index %d but snapshot ends at %d", first, i)
	case i <= last && es[i-first].Term == s.snap.Term:
		s.entries = es[i-first+1:]
	default:
		s.entries = nil
	}
	return nil
}

// Snapshot file: [crc32c uint32][index uint64][term uint64][data], with the
// checksum covering everything after it.
func encodeSnapshot(snap Snapshot) []byte {
	b := make([]byte, 20+len(snap.Data))
	binary.LittleEndian.PutUint64(b[4:], snap.Index)
	binary.LittleEndian.PutUint64(b[12:], snap.Term)
	copy(b[20:], snap.Data)
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))
	return b
}

func decodeSnapshot(b []byte) (Snapshot, error) {
	if len(b) < 20 || binary.LittleEndian.Uint32(b) != crc32.Checksum(b[4:], crcTable) {
		return Snapshot{}, errors.New("raft: snapshot file is corrupt")
	}
	return Snapshot{
		Index: binary.LittleEndian.Uint64(b[4:]),
		Term:  binary.LittleEndian.Uint64(b[12:]),
		Data:  b[20:],
	}, nil
}
