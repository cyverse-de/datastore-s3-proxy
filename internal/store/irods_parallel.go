package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"sync"

	"github.com/cyverse/go-irodsclient/irods/common"
	"github.com/cyverse/go-irodsclient/irods/connection"
	irodsapi "github.com/cyverse/go-irodsclient/irods/fs"
	"github.com/cyverse/go-irodsclient/irods/types"
)

// parallelWriter uses iRODS replica tokens: the primary open creates the
// replica and issues a token, and every WriteAt opens the same replica with
// that token on its own connection. The object is finalized when the
// primary closes.
type parallelWriter struct {
	s         *IRODS
	path      string
	conn      *connection.IRODSConnection
	h         *types.IRODSFileHandle
	token     string
	hierarchy string

	// mu is held for reading by every WriteAt and for writing by Close, so
	// the primary never closes under an in-flight write.
	mu     sync.RWMutex
	closed bool
}

func (s *IRODS) CreateParallel(ctx context.Context, p string) (ParallelWriter, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	w, err := s.openParallel(p)
	if err != nil {
		s.release()
		return nil, err
	}
	return w, nil
}

func (s *IRODS) openParallel(p string) (*parallelWriter, error) {
	if err := s.fs.MakeDir(path.Dir(p), true); err != nil {
		return nil, mapError(path.Dir(p), err)
	}
	conn, err := s.fs.GetIOConnection(false)
	if err != nil {
		return nil, fmt.Errorf("getting an iRODS connection: %w", err)
	}
	// The final size isn't known yet; iRODS accepts 0 and sets the size
	// from what was written when the primary closes.
	h, err := irodsapi.OpenDataObjectForPutParallel(conn, p, "", string(types.FileOpenModeWriteOnly),
		common.OPER_TYPE_NONE, s.threads, 0, map[common.KeyWord]string{})
	if err != nil {
		return nil, errors.Join(mapError(p, err), s.fs.ReturnIOConnection(conn))
	}
	token, hierarchy, err := irodsapi.GetReplicaAccessInfo(conn, h)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("getting the replica token for %s: %w", p, err),
			irodsapi.CloseDataObject(conn, h), s.fs.ReturnIOConnection(conn))
	}
	return &parallelWriter{s: s, path: p, conn: conn, h: h, token: token, hierarchy: hierarchy}, nil
}

func (w *parallelWriter) WriteAt(ctx context.Context, r io.Reader, off int64) (int64, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return 0, fmt.Errorf("%s: parallel writer is closed", w.path)
	}
	var n int64
	err := w.s.withSlot(ctx, func() error {
		conn, err := w.s.fs.GetIOConnection(false)
		if err != nil {
			return fmt.Errorf("getting an iRODS connection: %w", err)
		}
		n, err = w.writeRange(conn, r, off)
		// The Data Store's policy notes each open for write in per-connection
		// state that only a DATA_OBJ_CLOSE clears, and replica closes aren't
		// that. A pooled connection would carry the note into its next close,
		// which would then checksum this object mid-upload.
		w.s.fs.GetIOSession().DiscardConnection(conn)
		return err
	})
	return n, err
}

func (w *parallelWriter) writeRange(conn *connection.IRODSConnection, r io.Reader, off int64) (int64, error) {
	h, _, err := irodsapi.OpenDataObjectWithReplicaToken(conn, w.path, "", string(types.FileOpenModeWriteOnly),
		w.token, w.hierarchy, w.s.threads, 0, map[common.KeyWord]string{})
	if err != nil {
		return 0, mapError(w.path, err)
	}
	n, err := w.copyAt(conn, h, r, off)
	return n, errors.Join(err, mapError(w.path, irodsapi.CloseDataObjectReplica(conn, h)))
}

func (w *parallelWriter) copyAt(conn *connection.IRODSConnection, h *types.IRODSFileHandle, r io.Reader, off int64) (int64, error) {
	if _, err := irodsapi.SeekDataObject(conn, h, off, types.SeekSet); err != nil {
		return 0, mapError(w.path, err)
	}
	buf := make([]byte, ioBufferSize)
	var n int64
	for {
		m, readErr := io.ReadFull(r, buf)
		if m > 0 {
			if err := irodsapi.WriteDataObject(conn, h, buf[:m]); err != nil {
				return n, mapError(w.path, err)
			}
			n += int64(m)
		}
		switch {
		case readErr == io.EOF || errors.Is(readErr, io.ErrUnexpectedEOF):
			return n, nil
		case readErr != nil:
			return n, readErr
		}
	}
}

func (w *parallelWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	defer w.s.release()
	return errors.Join(mapError(w.path, irodsapi.CloseDataObject(w.conn, w.h)), w.s.fs.ReturnIOConnection(w.conn))
}

func (w *parallelWriter) Abort() error {
	closeErr := w.Close()
	removeErr := ignoreNotFound(mapError(w.path, w.s.fs.RemoveFile(w.path, true)))
	return errors.Join(closeErr, removeErr)
}
