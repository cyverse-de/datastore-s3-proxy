package store

import (
	"context"
	"fmt"
	"io"
	"path"
	"sync"
)

// memParallelWriter writes straight into the stored object, as iRODS
// replica-token writes do, so the partial object is visible while open.
type memParallelWriter struct {
	m  *Memory
	p  string
	mu sync.RWMutex
	// closed is guarded by mu.
	closed bool
}

func (m *Memory) CreateParallel(_ context.Context, p string) (ParallelWriter, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.denied(p); err != nil {
		return nil, err
	}
	if m.dirs[p] {
		return nil, &WrongTypeError{Path: p}
	}
	m.putLocked(p, nil)
	return &memParallelWriter{m: m, p: path.Clean(p)}, nil
}

func (w *memParallelWriter) WriteAt(_ context.Context, r io.Reader, off int64) (int64, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return 0, fmt.Errorf("%s: parallel writer is closed", w.p)
	}
	data, err := io.ReadAll(r)
	w.m.mu.Lock()
	defer w.m.mu.Unlock()
	buf, ok := w.m.files[w.p]
	if !ok {
		return 0, &NotFoundError{Path: w.p}
	}
	if end := off + int64(len(data)); end > int64(len(buf)) {
		buf = append(buf, make([]byte, end-int64(len(buf)))...)
	}
	copy(buf[off:], data)
	w.m.files[w.p] = buf
	w.m.mtime[w.p] = now()
	return int64(len(data)), err
}

func (w *memParallelWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return nil
}

func (w *memParallelWriter) Abort() error {
	if err := w.Close(); err != nil {
		return err
	}
	return w.m.RemoveFile(context.Background(), w.p, false)
}
