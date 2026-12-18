package s3

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"sync"
	"time"

	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

// Multipart parts go straight to (n-1)*partSize in <upload dir>/assembled
// when their length is known and fits; others are staged as their own
// objects (see the README). The record of where each part went lives only in
// memory, which assumes one proxy process per user.

// partRecord says where the latest copy of a part's data is.
type partRecord struct {
	inPlace bool  // in the assembled object at off, else staged at partPath
	off     int64 // offset in the assembled object
	size    int64
	md5     string
}

type upload struct {
	dir string

	mu sync.Mutex
	// writer holds the assembled object open while parts can still go in
	// place. Once closed, by Complete or for being idle, it isn't reopened,
	// since reopening would truncate the parts already written.
	writer    store.ParallelWriter
	assembled bool  // the assembled object exists
	partSize  int64 // set when the writer opens
	parts     map[int]partRecord
	active    int // part writes in flight
	lastUsed  time.Time
	finishing bool
	// broken is why closing the writer failed. The assembled object's
	// contents are then unknown, so the upload can't complete.
	broken error
}

type uploadTable struct {
	mu         sync.Mutex
	uploads    map[string]*upload
	writers    int
	maxWriters int
}

func newUploadTable(maxWriters int) *uploadTable {
	return &uploadTable{uploads: map[string]*upload{}, maxWriters: maxWriters}
}

func (t *uploadTable) add(id, dir string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.uploads[id] = &upload{dir: dir, parts: map[int]partRecord{}, lastUsed: time.Now()}
}

func (t *uploadTable) get(id string) *upload {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.uploads[id]
}

func (t *uploadTable) remove(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.uploads, id)
}

func (t *uploadTable) all() map[string]*upload {
	t.mu.Lock()
	defer t.mu.Unlock()
	return maps.Clone(t.uploads)
}

// reserveWriter claims one of the open-writer slots. Each open writer pins
// an iRODS connection, so the cap keeps connections free for everything else.
func (t *uploadTable) reserveWriter() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.writers >= t.maxWriters {
		return false
	}
	t.writers++
	return true
}

func (t *uploadTable) releaseWriter() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.writers--
}

func errUploadBusy() *apiError {
	return newError(http.StatusConflict, "OperationAborted", "another request is completing or aborting this upload")
}

// placement is where a part's data goes; writer is nil for a staged part.
type placement struct {
	writer store.ParallelWriter
	off    int64
}

// beginPart registers a part write and decides where it goes. The caller
// must call endPart.
func (s *Server) beginPart(ctx context.Context, u *upload, n int, length int64) (placement, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.finishing {
		return placement{}, errUploadBusy()
	}
	u.active++
	u.lastUsed = time.Now()

	// Writing in place needs the length up front, so a part can't run past
	// its slot into the next one.
	if length <= 0 {
		return placement{}, nil
	}
	if !u.assembled && s.uploads.reserveWriter() {
		w, err := s.cfg.Store.CreateParallel(ctx, u.dir+"/assembled")
		if err != nil {
			s.uploads.releaseWriter()
			slog.WarnContext(ctx, "opening a multipart upload for in-place writes failed; its parts will be staged and joined on Complete",
				"request_id", requestIDFrom(ctx), "path", u.dir, "error", err)
			return placement{}, nil
		}
		u.writer, u.assembled, u.partSize = w, true, length
	}
	if u.writer == nil || length > u.partSize {
		return placement{}, nil
	}
	return placement{writer: u.writer, off: int64(n-1) * u.partSize}, nil
}

func (u *upload) endPart(n int, rec *partRecord) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.active--
	u.lastUsed = time.Now()
	if rec != nil {
		u.parts[n] = *rec
	}
}

// writePartInPlace streams a part into its slot. Bytes past the declared
// length are never written; they make the body fail verification instead.
func (s *Server) writePartInPlace(ctx context.Context, pl placement, b *body) (http.Header, error) {
	if _, err := pl.writer.WriteAt(ctx, io.LimitReader(b, b.wantLen), pl.off); err != nil {
		return nil, err
	}
	if _, err := io.Copy(io.Discard, b); err != nil {
		return nil, err
	}
	return b.Verify()
}

// closeWriter finishes the assembled object. The caller holds u.mu.
func (s *Server) closeWriter(ctx context.Context, u *upload) {
	if u.writer == nil {
		return
	}
	err := u.writer.Close()
	u.writer = nil
	s.uploads.releaseWriter()
	if err != nil {
		u.broken = err
		slog.ErrorContext(ctx, "closing a multipart upload's in-place object failed; the upload can't be completed and the client must start it again",
			"request_id", requestIDFrom(ctx), "path", u.dir, "error", err)
	}
}

// CloseIdleWriters closes in-place writers of uploads that have had no part
// activity for longer than idle, freeing their iRODS connections. Their
// remaining parts are staged and joined on Complete.
func (s *Server) CloseIdleWriters(ctx context.Context, idle time.Duration) {
	for id, u := range s.uploads.all() {
		u.mu.Lock()
		if u.writer != nil && !u.finishing && u.active == 0 && time.Since(u.lastUsed) > idle {
			slog.InfoContext(ctx, "closing an idle multipart upload's in-place writer", "upload_id", id, "idle", time.Since(u.lastUsed).Round(time.Second))
			s.closeWriter(ctx, u)
		}
		u.mu.Unlock()
	}
}

// listedPart is a part named in a Complete request, with its record.
type listedPart struct {
	n int
	partRecord
}

// startComplete checks the parts a Complete request lists against what was
// uploaded and marks the upload as finishing.
func (u *upload) startComplete(req *completeMultipartUpload) ([]listedPart, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.finishing {
		return nil, errUploadBusy()
	}
	if u.broken != nil {
		return nil, fmt.Errorf("upload is unusable after an earlier failure: %w", u.broken)
	}
	listed := make([]listedPart, 0, len(req.Parts))
	for _, part := range req.Parts {
		rec, ok := u.parts[part.PartNumber]
		if !ok {
			return nil, newError(http.StatusBadRequest, "InvalidPart", fmt.Sprintf("part %d was not uploaded", part.PartNumber))
		}
		if trimETag(part.ETag) != rec.md5 {
			return nil, newError(http.StatusBadRequest, "InvalidPart", fmt.Sprintf("part %d's ETag doesn't match", part.PartNumber))
		}
		listed = append(listed, listedPart{n: part.PartNumber, partRecord: rec})
	}
	u.finishing = true
	return listed, nil
}

func (u *upload) abandonComplete() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.finishing = false
}

func (s *Server) removeUploadDir(ctx context.Context, dir string) {
	if err := s.cfg.Store.RemoveDir(ctx, dir, true); err != nil {
		slog.WarnContext(ctx, "removing a finished upload's staging collection failed; the stale-upload sweep will retry",
			"request_id", requestIDFrom(ctx), "path", dir, "error", err)
	}
}

// abortUpload closes and discards an upload's in-place object.
func (s *Server) abortUpload(ctx context.Context, id string, u *upload) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.finishing {
		return errUploadBusy()
	}
	u.finishing = true
	if u.writer != nil {
		if err := u.writer.Abort(); err != nil {
			slog.WarnContext(ctx, "discarding an aborted upload's in-place object failed; removing its collection will retry",
				"request_id", requestIDFrom(ctx), "path", u.dir, "error", err)
		}
		u.writer = nil
		s.uploads.releaseWriter()
	}
	s.uploads.remove(id)
	return nil
}
