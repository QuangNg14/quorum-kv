package raft

import (
	"errors"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
)

// Disk is the durable medium under Storage.
type Disk interface {
	// ReadFile returns the contents of name, or nil if it does not exist.
	ReadFile(name string) ([]byte, error)
	Append(name string, data []byte) error
	// Sync makes earlier appends to name durable.
	Sync(name string) error
	Truncate(name string, size int64) error
}

// OSDisk stores files in a directory and syncs with fsync.
type OSDisk struct {
	dir   string
	files map[string]*os.File
}

func NewOSDisk(dir string) (*OSDisk, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &OSDisk{dir: dir, files: map[string]*os.File{}}, nil
}

func (d *OSDisk) ReadFile(name string) ([]byte, error) {
	b, err := os.ReadFile(filepath.Join(d.dir, name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return b, err
}

func (d *OSDisk) Append(name string, data []byte) error {
	f, err := d.open(name)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return err
}

func (d *OSDisk) Sync(name string) error {
	f, err := d.open(name)
	if err != nil {
		return err
	}
	return f.Sync()
}

func (d *OSDisk) Truncate(name string, size int64) error {
	d.close(name)
	return os.Truncate(filepath.Join(d.dir, name), size)
}

// Close closes open files. Unsynced appends may be lost.
func (d *OSDisk) Close() {
	for name := range d.files {
		d.close(name)
	}
}

func (d *OSDisk) open(name string) (*os.File, error) {
	if f, ok := d.files[name]; ok {
		return f, nil
	}
	f, err := os.OpenFile(filepath.Join(d.dir, name), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	d.files[name] = f
	return f, nil
}

func (d *OSDisk) close(name string) {
	if f, ok := d.files[name]; ok {
		f.Close()
		delete(d.files, name)
	}
}

// ErrPowerLoss is returned by a MemDisk sync that was set to fail.
var ErrPowerLoss = errors.New("simulated power loss during fsync")

// MemDisk is an in-memory Disk for deterministic simulation. Crash discards
// a random part of each file's unsynced tail, which can leave a torn record.
type MemDisk struct {
	files map[string]*memFile
	// FailSync makes the next Sync fail with ErrPowerLoss without syncing.
	FailSync bool
}

type memFile struct {
	data   []byte
	synced int
}

func NewMemDisk() *MemDisk { return &MemDisk{files: map[string]*memFile{}} }

func (d *MemDisk) ReadFile(name string) ([]byte, error) {
	f, ok := d.files[name]
	if !ok {
		return nil, nil
	}
	return slices.Clone(f.data), nil
}

func (d *MemDisk) Append(name string, data []byte) error {
	f := d.file(name)
	f.data = append(f.data, data...)
	return nil
}

func (d *MemDisk) Sync(name string) error {
	if d.FailSync {
		d.FailSync = false
		return ErrPowerLoss
	}
	f := d.file(name)
	f.synced = len(f.data)
	return nil
}

func (d *MemDisk) Truncate(name string, size int64) error {
	f := d.file(name)
	f.data = f.data[:size]
	f.synced = min(f.synced, int(size))
	return nil
}

// Crash keeps each file's synced prefix plus a random prefix of the rest.
func (d *MemDisk) Crash(r *rand.Rand) {
	names := make([]string, 0, len(d.files))
	for name := range d.files {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		f := d.files[name]
		keep := f.synced + r.IntN(len(f.data)-f.synced+1)
		f.data = slices.Clone(f.data[:keep])
		f.synced = keep
	}
	d.FailSync = false
}

func (d *MemDisk) file(name string) *memFile {
	f, ok := d.files[name]
	if !ok {
		f = &memFile{}
		d.files[name] = f
	}
	return f
}
