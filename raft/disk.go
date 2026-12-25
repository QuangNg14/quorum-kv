package raft

import (
	"errors"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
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
	// WriteFile atomically and durably replaces the contents of name.
	WriteFile(name string, data []byte) error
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

// WriteFile writes a temporary file, fsyncs it and renames it over name.
func (d *OSDisk) WriteFile(name string, data []byte) error {
	d.close(name)
	path := filepath.Join(d.dir, name)
	f, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	return d.syncDir()
}

// syncDir makes a newly created or renamed file's directory entry durable.
// Go cannot fsync a directory on Windows, so there a power failure soon
// after creating the log or replacing the snapshot could undo that change.
func (d *OSDisk) syncDir() error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(d.dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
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
	path := filepath.Join(d.dir, name)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE|os.O_EXCL, 0o644)
	switch {
	case errors.Is(err, fs.ErrExist):
		f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	case err == nil:
		if err = d.syncDir(); err != nil {
			f.Close()
		}
	}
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

// ErrCrashDuringSync is returned by a MemDisk sync that was set to fail.
var ErrCrashDuringSync = errors.New("simulated crash during fsync")

// MemDisk is an in-memory Disk for deterministic simulation. Crash discards
// a random part of each file's unsynced tail, which can leave a torn record,
// and may scramble what is left of it, as when sectors reach the disk out of
// order.
// WriteFile is atomic and durable at once, so MemDisk assumes renames and
// directory entries survive a crash.
type MemDisk struct {
	files map[string]*memFile
	// FailSync makes the next Sync fail with ErrCrashDuringSync without syncing.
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
		return ErrCrashDuringSync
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

func (d *MemDisk) WriteFile(name string, data []byte) error {
	d.files[name] = &memFile{data: slices.Clone(data), synced: len(data)}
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
		if keep > f.synced && r.IntN(2) == 0 {
			lost := f.data[f.synced+r.IntN(keep-f.synced):]
			clear(lost[:1+r.IntN(len(lost))])
		}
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
