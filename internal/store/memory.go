package store

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // the Data Store's checksum algorithm
	"encoding/hex"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
)

// Memory is an in-memory Store for tests.
type Memory struct {
	mu    sync.Mutex
	files map[string][]byte
	dirs  map[string]bool
	mtime map[string]time.Time
	md5s  map[string]string
	// Denied paths return AccessDeniedError from every operation.
	Denied map[string]bool
}

// NewMemory returns an empty Memory store with "/" as its only collection.
func NewMemory() *Memory {
	return &Memory{
		files:  map[string][]byte{},
		dirs:   map[string]bool{"/": true},
		mtime:  map[string]time.Time{},
		md5s:   map[string]string{},
		Denied: map[string]bool{},
	}
}

// now is the modification time the fake gives new data, truncated to the
// precision iRODS reports.
func now() time.Time { return time.Now().UTC().Truncate(time.Second) }

// Put stores a data object with its checksum, creating its parent
// collections. Objects written through Create, Copy or Rename get no
// checksum until ComputeChecksums runs, as in the Data Store, which
// computes them shortly after a write.
func (m *Memory) Put(p string, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putLocked(p, data)
	m.md5s[p] = dataMD5(data)
}

func (m *Memory) putLocked(p string, data []byte) {
	m.mkdirLocked(path.Dir(p))
	m.files[p] = bytes.Clone(data)
	m.mtime[p] = now()
	delete(m.md5s, p)
}

// ComputeChecksums records a checksum for every data object that lacks one.
func (m *Memory) ComputeChecksums() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for p, data := range m.files {
		if m.md5s[p] == "" {
			m.md5s[p] = dataMD5(data)
		}
	}
}

func dataMD5(data []byte) string {
	sum := md5.Sum(data) //nolint:gosec // the Data Store's checksum algorithm
	return hex.EncodeToString(sum[:])
}

// Get returns a data object's contents.
func (m *Memory) Get(p string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[p]
	return bytes.Clone(data), ok
}

// Paths returns every data object path, sorted.
func (m *Memory) Paths() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Sorted(maps.Keys(m.files))
}

func (m *Memory) mkdirLocked(p string) {
	for ; p != "/" && p != "."; p = path.Dir(p) {
		m.dirs[p] = true
	}
}

// fileEntry describes the data object at p; the caller holds the lock.
func (m *Memory) fileEntry(p string) Entry {
	return Entry{Path: p, Name: path.Base(p), Size: int64(len(m.files[p])), ModTime: m.mtime[p], MD5: m.md5s[p]}
}

func (m *Memory) denied(p string) error {
	for q := p; ; q = path.Dir(q) {
		if m.Denied[q] {
			return &AccessDeniedError{Path: p}
		}
		if q == "/" || q == "." {
			return nil
		}
	}
}

func (m *Memory) Stat(_ context.Context, p string) (*Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(p); err != nil {
		return nil, err
	}
	if _, ok := m.files[p]; ok {
		e := m.fileEntry(p)
		return &e, nil
	}
	if m.dirs[p] {
		return &Entry{Path: p, Name: path.Base(p), IsDir: true}, nil
	}
	return nil, &NotFoundError{Path: p}
}

type memReader struct{ *bytes.Reader }

func (memReader) Close() error { return nil }

func (m *Memory) Open(_ context.Context, p string) (ReadSeekCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(p); err != nil {
		return nil, err
	}
	data, ok := m.files[p]
	if !ok {
		if m.dirs[p] {
			return nil, &WrongTypeError{Path: p}
		}
		return nil, &NotFoundError{Path: p}
	}
	return memReader{bytes.NewReader(bytes.Clone(data))}, nil
}

type memWriter struct {
	m   *Memory
	p   string
	buf bytes.Buffer
}

func (w *memWriter) Write(b []byte) (int, error) { return w.buf.Write(b) }

func (w *memWriter) Commit() error {
	w.m.mu.Lock()
	defer w.m.mu.Unlock()
	w.m.putLocked(w.p, w.buf.Bytes())
	return nil
}

func (w *memWriter) Abort() error { return w.m.RemoveFile(context.Background(), w.p, false) }

func (m *Memory) Create(_ context.Context, p string) (ObjectWriter, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(p); err != nil {
		return nil, err
	}
	if m.dirs[p] {
		return nil, &WrongTypeError{Path: p}
	}
	m.mkdirLocked(path.Dir(p))
	m.files[p] = nil
	m.mtime[p] = now()
	return &memWriter{m: m, p: p}, nil
}

func (m *Memory) ListDir(_ context.Context, p string) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(p); err != nil {
		return nil, err
	}
	if !m.dirs[p] {
		return nil, &NotFoundError{Path: p}
	}
	var entries []Entry
	for f := range m.files {
		if path.Dir(f) == p {
			entries = append(entries, m.fileEntry(f))
		}
	}
	for d := range m.dirs {
		if d != p && path.Dir(d) == p {
			entries = append(entries, Entry{Path: d, Name: path.Base(d), IsDir: true})
		}
	}
	return entries, nil
}

func (m *Memory) ListTree(_ context.Context, root string) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(root); err != nil {
		return nil, err
	}
	if !m.dirs[root] {
		return nil, &NotFoundError{Path: root}
	}
	var entries []Entry
	for f := range m.files {
		if strings.HasPrefix(f, strings.TrimSuffix(root, "/")+"/") {
			entries = append(entries, m.fileEntry(f))
		}
	}
	return entries, nil
}

func (m *Memory) MakeDir(_ context.Context, p string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(p); err != nil {
		return err
	}
	m.mkdirLocked(p)
	return nil
}

func (m *Memory) RemoveFile(_ context.Context, p string, _ bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(p); err != nil {
		return err
	}
	delete(m.files, p)
	delete(m.mtime, p)
	delete(m.md5s, p)
	return nil
}

func (m *Memory) RemoveDir(_ context.Context, p string, recursive bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(p); err != nil {
		return err
	}
	prefix := p + "/"
	for f := range m.files {
		if strings.HasPrefix(f, prefix) {
			if !recursive {
				return &NotEmptyError{Path: p}
			}
			delete(m.files, f)
			delete(m.mtime, f)
			delete(m.md5s, f)
		}
	}
	if !recursive {
		for d := range m.dirs {
			if strings.HasPrefix(d, prefix) {
				return &NotEmptyError{Path: p}
			}
		}
	}
	for d := range m.dirs {
		if d == p || strings.HasPrefix(d, prefix) {
			delete(m.dirs, d)
		}
	}
	return nil
}

func (m *Memory) Copy(_ context.Context, src, dst string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(src); err != nil {
		return err
	}
	if err := m.denied(dst); err != nil {
		return err
	}
	data, ok := m.files[src]
	if !ok {
		return &NotFoundError{Path: src}
	}
	m.putLocked(dst, data)
	return nil
}

func (m *Memory) Rename(_ context.Context, src, dst string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(src); err != nil {
		return err
	}
	if err := m.denied(dst); err != nil {
		return err
	}
	data, ok := m.files[src]
	if !ok {
		return &NotFoundError{Path: src}
	}
	m.mkdirLocked(path.Dir(dst))
	m.files[dst] = data
	m.mtime[dst] = m.mtime[src]
	m.md5s[dst] = m.md5s[src]
	delete(m.files, src)
	delete(m.mtime, src)
	delete(m.md5s, src)
	return nil
}
