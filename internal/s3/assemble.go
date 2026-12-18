package s3

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

// finishUpload moves the listed parts' data to target and removes the upload.
func (s *Server) finishUpload(ctx context.Context, u *upload, listed []listedPart, target string) error {
	assembled := u.dir + "/assembled"
	u.mu.Lock()
	fast := u.writer != nil && u.uniform(listed)
	u.mu.Unlock()

	if fast {
		if err := s.fillStagedParts(ctx, u, listed); err != nil {
			return err
		}
	}
	u.mu.Lock()
	s.closeWriter(ctx, u)
	broken := u.broken
	u.mu.Unlock()
	if broken != nil {
		return broken
	}

	src := ""
	if fast {
		want := totalSize(listed)
		e, err := s.cfg.Store.Stat(ctx, assembled)
		switch {
		case err != nil:
			return err
		case e.Size == want:
			src = assembled
		default:
			slog.WarnContext(ctx, "a multipart upload's in-place object has the wrong size, probably from an interrupted part write past the end; joining the parts instead",
				"request_id", requestIDFrom(ctx), "path", assembled, "size", e.Size, "want", want)
		}
	}
	if src == "" {
		src = u.dir + "/joined"
		if err := s.join(ctx, u.dir, listed, src); err != nil {
			return err
		}
	}
	if err := s.cfg.Store.Rename(ctx, src, target); err != nil {
		return err
	}
	s.removeUploadDir(ctx, u.dir)
	return nil
}

// uniform reports whether the listed parts are 1..k with every part but the
// last exactly partSize, and no part beyond k written in place. The caller
// holds u.mu.
func (u *upload) uniform(listed []listedPart) bool {
	for i, p := range listed {
		last := i == len(listed)-1
		if p.n != i+1 || p.size > u.partSize || (!last && p.size != u.partSize) {
			return false
		}
	}
	for n, rec := range u.parts {
		if rec.inPlace && n > len(listed) {
			return false
		}
	}
	return true
}

func totalSize(listed []listedPart) int64 {
	var n int64
	for _, p := range listed {
		n += p.size
	}
	return n
}

// fillStagedParts copies parts that were staged into their slots.
func (s *Server) fillStagedParts(ctx context.Context, u *upload, listed []listedPart) error {
	for _, p := range listed {
		if p.inPlace {
			continue
		}
		src, err := s.cfg.Store.Open(ctx, partPath(u.dir, p.n))
		if err != nil {
			return err
		}
		_, err = u.writer.WriteAt(ctx, src, int64(p.n-1)*u.partSize)
		if err = errors.Join(err, src.Close()); err != nil {
			return err
		}
	}
	return nil
}

// join concatenates the listed parts' byte ranges into dst.
func (s *Server) join(ctx context.Context, dir string, listed []listedPart, dst string) error {
	w, err := s.cfg.Store.Create(ctx, dst)
	if err != nil {
		return err
	}
	for _, p := range listed {
		srcPath := partPath(dir, p.n)
		if p.inPlace {
			srcPath = dir + "/assembled"
		}
		if err := copyRange(ctx, s.cfg.Store, w, srcPath, p.off, p.size); err != nil {
			return errors.Join(err, w.Abort())
		}
	}
	return w.Commit()
}

func copyRange(ctx context.Context, st store.Store, dst io.Writer, p string, off, size int64) error {
	src, err := st.Open(ctx, p)
	if err != nil {
		return err
	}
	if _, err = src.Seek(off, io.SeekStart); err == nil {
		_, err = io.CopyN(dst, src, size)
	}
	return errors.Join(err, src.Close())
}
