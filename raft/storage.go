package raft

import (
	"encoding/binary"
	"hash/crc32"
)

const walFile = "wal"

// WAL record types. Each record is [length uint32][crc32c uint32][payload],
// where payload[0] is the type and the checksum covers the payload.
const (
	recHardState byte = iota + 1 // term uint64, vote uint64
	recEntry                     // index uint64, term uint64, data
	recTruncate                  // index uint64: drop entries from index on
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Storage persists a node's hard state and log in an append-only write-ahead
// log of checksummed records. Writes are buffered until Sync, which writes
// them and fsyncs. The first error is sticky: after a failed write or fsync
// the durable state is unknown, so the node must stop rather than continue.
type Storage struct {
	disk Disk
	buf  []byte
	err  error

	hs      HardState
	entries []Entry
}

// OpenStorage recovers state from d. A record that is incomplete or fails
// its checksum is treated as a write torn by a crash: it and everything after
// it are discarded and the file is truncated before new records are added.
func OpenStorage(d Disk) (*Storage, error) {
	s := &Storage{disk: d}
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
	return s, nil
}

// State returns the recovered hard state and log entries.
func (s *Storage) State() (HardState, []Entry) {
	return s.hs, s.entries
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
	switch {
	case p[0] == recHardState && len(p) == 17:
		s.hs = HardState{Term: binary.LittleEndian.Uint64(p[1:]), Vote: int(binary.LittleEndian.Uint64(p[9:]))}
	case p[0] == recEntry && len(p) >= 17:
		e := Entry{Index: binary.LittleEndian.Uint64(p[1:]), Term: binary.LittleEndian.Uint64(p[9:])}
		if len(p) > 17 {
			e.Data = p[17:]
		}
		if e.Index != uint64(len(s.entries))+1 {
			return false
		}
		s.entries = append(s.entries, e)
	case p[0] == recTruncate && len(p) == 9:
		i := binary.LittleEndian.Uint64(p[1:])
		if i == 0 || i > uint64(len(s.entries))+1 {
			return false
		}
		s.entries = s.entries[:i-1]
	default:
		return false
	}
	return true
}
