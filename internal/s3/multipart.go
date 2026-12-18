package s3

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cyverse-de/irods-s3-proxy/internal/store"
)

// Multipart uploads are staged as one data object per part in a collection
// under StagingRoot named by the upload ID, then concatenated into the
// target on Complete. That keeps the proxy stateless and accepts parts of
// any size in any order, at the cost of copying every byte a second time.

const maxPartNumber = 10000

// keepAliveInterval is how often Complete sends whitespace while it
// assembles a large object, so clients and gateways don't time out.
const keepAliveInterval = 10 * time.Second

var uploadIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

func (s *Server) uploadDir(uploadID string) (string, error) {
	if !uploadIDPattern.MatchString(uploadID) {
		return "", errNoSuchUpload()
	}
	return s.cfg.StagingRoot + "/" + uploadID, nil
}

func (s *Server) requireUpload(ctx context.Context, uploadID string) (string, error) {
	dir, err := s.uploadDir(uploadID)
	if err != nil {
		return "", err
	}
	e, err := s.cfg.Store.Stat(ctx, dir)
	if _, ok := errors.AsType[*store.NotFoundError](err); ok || (err == nil && !e.IsDir) {
		return "", errNoSuchUpload()
	}
	return dir, err
}

func partPath(dir string, n int) string { return fmt.Sprintf("%s/part-%05d", dir, n) }

func (s *Server) createMultipartUpload(w http.ResponseWriter, r *http.Request, b *bucket, key string) error {
	if isFolderKey(key) {
		return errInvalidArgument("multipart uploads can't target a folder key")
	}
	p, err := b.objectPath(key)
	if err != nil {
		return err
	}

	uploadID := randomHex(16)
	dir, err := s.uploadDir(uploadID)
	if err != nil {
		return err
	}
	infoFrom(r.Context()).irods = p + " via " + dir

	if err := s.cfg.Store.MakeDir(r.Context(), dir); err != nil {
		return err
	}
	writeXML(w, http.StatusOK, initiateMultipartUploadResult{Xmlns: s3Namespace, Bucket: b.name, Key: key, UploadID: uploadID})
	return nil
}

func (s *Server) uploadPart(w http.ResponseWriter, r *http.Request, uploadID, partNumber string) error {
	n, err := strconv.Atoi(partNumber)
	if err != nil || n < 1 || n > maxPartNumber {
		return errInvalidArgument(fmt.Sprintf("partNumber must be between 1 and %d", maxPartNumber))
	}
	dir, err := s.requireUpload(r.Context(), uploadID)
	if err != nil {
		return err
	}
	p := partPath(dir, n)
	infoFrom(r.Context()).irods = p

	body, err := newBody(r)
	if err != nil {
		return err
	}
	return s.writeObjectResponse(w, r, p, body)
}

func (s *Server) completeMultipartUpload(w http.ResponseWriter, r *http.Request, b *bucket, key, uploadID string) error {
	target, err := b.objectPath(key)
	if err != nil {
		return err
	}
	dir, err := s.requireUpload(r.Context(), uploadID)
	if err != nil {
		return err
	}
	infoFrom(r.Context()).irods = target + " via " + dir

	var req completeMultipartUpload
	if err := readXML(r.Body, &req); err != nil {
		return err
	}
	if len(req.Parts) == 0 {
		return newError(http.StatusBadRequest, "MalformedXML", "the upload must list at least one part")
	}
	parts := make([]string, 0, len(req.Parts))
	partMD5s := make([]string, 0, len(req.Parts))
	for i, part := range req.Parts {
		if i > 0 && part.PartNumber <= req.Parts[i-1].PartNumber {
			return newError(http.StatusBadRequest, "InvalidPartOrder", "parts must be listed in ascending order")
		}
		p := partPath(dir, part.PartNumber)
		e, err := s.cfg.Store.Stat(r.Context(), p)
		if _, ok := errors.AsType[*store.NotFoundError](err); ok {
			return newError(http.StatusBadRequest, "InvalidPart", fmt.Sprintf("part %d was not uploaded", part.PartNumber))
		}
		if err != nil {
			return err
		}
		// A part's ETag is its MD5. iRODS may not have recorded the MD5 yet,
		// in which case the client's value can't be checked here.
		partMD5 := strings.Trim(part.ETag, `"`)
		if e.MD5 != "" && partMD5 != e.MD5 {
			return newError(http.StatusBadRequest, "InvalidPart", fmt.Sprintf("part %d's ETag doesn't match", part.PartNumber))
		}
		parts = append(parts, p)
		partMD5s = append(partMD5s, partMD5)
	}
	finalETag, err := multipartETag(partMD5s)
	if err != nil {
		return newError(http.StatusBadRequest, "InvalidPart", "part ETags must be the values UploadPart returned: "+err.Error())
	}

	// From here on the status is 200 and errors go in the body, as S3 does
	// for long-running Completes.
	kw := startKeepAlive(w)
	if err := s.assemble(r.Context(), dir, parts, target); err != nil {
		apiErr := toAPIError(r.Context(), err)
		infoFrom(r.Context()).errCode = apiErr.Code
		kw.finish(errorBody{Code: apiErr.Code, Message: apiErr.Message, Resource: r.URL.Path, RequestID: requestIDFrom(r.Context())})
		return nil
	}
	kw.finish(completeMultipartUploadResult{Xmlns: s3Namespace, Location: r.URL.Path, Bucket: b.name, Key: key, ETag: finalETag})
	return nil
}

// assemble concatenates the parts into a staging object, moves it over the
// target and removes the upload.
func (s *Server) assemble(ctx context.Context, dir string, parts []string, target string) error {
	assembled := dir + "/assembled"
	dst, err := s.cfg.Store.Create(ctx, assembled)
	if err != nil {
		return err
	}
	for _, p := range parts {
		if err := appendPart(ctx, s.cfg.Store, dst, p); err != nil {
			return errors.Join(err, dst.Abort())
		}
	}
	if err := dst.Commit(); err != nil {
		return err
	}
	if err := s.cfg.Store.Rename(ctx, assembled, target); err != nil {
		return err
	}
	if err := s.cfg.Store.RemoveDir(ctx, dir, true); err != nil {
		slog.Warn("removing a completed upload's parts failed; the stale-upload sweep will retry",
			"request_id", requestIDFrom(ctx), "path", dir, "error", err)
	}
	return nil
}

func appendPart(ctx context.Context, st store.Store, dst io.Writer, p string) error {
	src, err := st.Open(ctx, p)
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, src)
	return errors.Join(err, src.Close())
}

func (s *Server) abortMultipartUpload(w http.ResponseWriter, r *http.Request, uploadID string) error {
	dir, err := s.uploadDir(uploadID)
	if err != nil {
		return err
	}
	infoFrom(r.Context()).irods = dir
	if err := s.cfg.Store.RemoveDir(r.Context(), dir, true); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// keepAliveWriter sends a 200 and then whitespace until the final XML body
// is ready.
type keepAliveWriter struct {
	mu   sync.Mutex
	w    http.ResponseWriter
	rc   *http.ResponseController
	stop chan struct{}
	done chan struct{}
}

func startKeepAlive(w http.ResponseWriter) *keepAliveWriter {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	kw := &keepAliveWriter{w: w, rc: http.NewResponseController(w), stop: make(chan struct{}), done: make(chan struct{})}
	kw.write(xml.Header)

	go func() {
		defer close(kw.done)
		ticker := time.NewTicker(keepAliveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-kw.stop:
				return
			case <-ticker.C:
				kw.write(" ")
			}
		}
	}()
	return kw
}

func (kw *keepAliveWriter) write(s string) {
	kw.mu.Lock()
	defer kw.mu.Unlock()
	if _, err := io.WriteString(kw.w, s); err != nil {
		return
	}
	if err := kw.rc.Flush(); err != nil {
		slog.Debug("flushing a keep-alive failed; the client probably disconnected", "error", err)
	}
}

func (kw *keepAliveWriter) finish(v any) {
	close(kw.stop)
	<-kw.done
	kw.mu.Lock()
	defer kw.mu.Unlock()
	writeXMLElement(kw.w, v)
}

// SweepStaleUploads removes multipart uploads older than maxAge, which
// clients abandoned without aborting.
func (s *Server) SweepStaleUploads(ctx context.Context, maxAge time.Duration) {
	entries, err := s.cfg.Store.ListDir(ctx, s.cfg.StagingRoot)
	if _, ok := errors.AsType[*store.NotFoundError](err); ok {
		return
	}
	if err != nil {
		slog.WarnContext(ctx, "listing multipart uploads for the stale-upload sweep failed; it will retry next time",
			"path", s.cfg.StagingRoot, "error", err)
		return
	}
	for _, e := range entries {
		if !e.IsDir || !uploadIDPattern.MatchString(e.Name) || time.Since(e.ModTime) < maxAge {
			continue
		}
		if err := s.cfg.Store.RemoveDir(ctx, e.Path, true); err != nil {
			slog.WarnContext(ctx, "removing a stale multipart upload failed; it will retry next time", "path", e.Path, "error", err)
			continue
		}
		slog.InfoContext(ctx, "removed a stale multipart upload", "path", e.Path, "created", e.ModTime)
	}
}
