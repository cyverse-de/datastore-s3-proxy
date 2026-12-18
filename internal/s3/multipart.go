package s3

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

const maxPartNumber = 10000

var uploadIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

func (s *Server) uploadDir(uploadID string) (string, error) {
	if !uploadIDPattern.MatchString(uploadID) {
		return "", errNoSuchUpload()
	}
	return s.cfg.StagingRoot + "/" + uploadID, nil
}

// requireStatelessUpload finds an upload this process has no state for,
// which happens after a restart. Only uploads that staged every part can
// continue; ones with an in-place object lost the record of its contents.
func (s *Server) requireStatelessUpload(ctx context.Context, uploadID string) (string, error) {
	dir, err := s.uploadDir(uploadID)
	if err != nil {
		return "", err
	}
	e, err := s.cfg.Store.Stat(ctx, dir)
	if _, ok := errors.AsType[*store.NotFoundError](err); ok || (err == nil && !e.IsDir) {
		return "", errNoSuchUpload()
	}
	if err != nil {
		return "", err
	}
	_, err = s.cfg.Store.Stat(ctx, dir+"/assembled")
	if _, ok := errors.AsType[*store.NotFoundError](err); ok {
		return dir, nil
	}
	if err != nil {
		return "", err
	}
	slog.WarnContext(ctx, "discarding a multipart upload whose in-place state was lost, probably to a proxy restart; the client must start it again",
		"request_id", requestIDFrom(ctx), "path", dir)
	s.removeUploadDir(ctx, dir)
	return "", errNoSuchUpload()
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
	s.uploads.add(uploadID, dir)
	writeXML(w, http.StatusOK, initiateMultipartUploadResult{Xmlns: s3Namespace, Bucket: b.name, Key: key, UploadID: uploadID})
	return nil
}

func (s *Server) uploadPart(w http.ResponseWriter, r *http.Request, uploadID, partNumber string) error {
	n, err := strconv.Atoi(partNumber)
	if err != nil || n < 1 || n > maxPartNumber {
		return errInvalidArgument(fmt.Sprintf("partNumber must be between 1 and %d", maxPartNumber))
	}
	ctx := r.Context()
	u := s.uploads.get(uploadID)
	if u == nil {
		dir, err := s.requireStatelessUpload(ctx, uploadID)
		if err != nil {
			return err
		}
		return s.stagePart(w, r, dir, n)
	}

	body, err := newBody(r)
	if err != nil {
		return err
	}
	pl, err := s.beginPart(ctx, u, n, body.wantLen)
	if err != nil {
		return err
	}
	var rec *partRecord
	defer func() { u.endPart(n, rec) }()

	var echo http.Header
	if pl.writer != nil {
		infoFrom(ctx).irods = fmt.Sprintf("%s/assembled@%d", u.dir, pl.off)
		echo, err = s.writePartInPlace(ctx, pl, body)
	} else {
		infoFrom(ctx).irods = partPath(u.dir, n)
		echo, err = s.writeObject(r, partPath(u.dir, n), body)
	}
	infoFrom(ctx).bytesIn = body.n
	if err != nil {
		return err
	}
	rec = &partRecord{inPlace: pl.writer != nil, off: pl.off, size: body.n, md5: body.MD5()}
	writePartResponse(w, echo, rec.md5)
	return nil
}

// stagePart stores a part of a stateless upload as its own data object.
func (s *Server) stagePart(w http.ResponseWriter, r *http.Request, dir string, n int) error {
	p := partPath(dir, n)
	infoFrom(r.Context()).irods = p
	body, err := newBody(r)
	if err != nil {
		return err
	}
	echo, err := s.writeObject(r, p, body)
	infoFrom(r.Context()).bytesIn = body.n
	if err != nil {
		return err
	}
	writePartResponse(w, echo, body.MD5())
	return nil
}

func writePartResponse(w http.ResponseWriter, echo http.Header, md5 string) {
	for name, values := range echo {
		w.Header()[name] = values
	}
	w.Header().Set("ETag", quoteETag(md5))
	w.WriteHeader(http.StatusOK)
}

func (s *Server) completeMultipartUpload(w http.ResponseWriter, r *http.Request, b *bucket, key, uploadID string) error {
	ctx := r.Context()
	target, err := b.objectPath(key)
	if err != nil {
		return err
	}
	var req completeMultipartUpload
	if err := readXML(r.Body, &req); err != nil {
		return err
	}
	if len(req.Parts) == 0 {
		return newError(http.StatusBadRequest, "MalformedXML", "the upload must list at least one part")
	}
	for i, part := range req.Parts {
		if i > 0 && part.PartNumber <= req.Parts[i-1].PartNumber {
			return newError(http.StatusBadRequest, "InvalidPartOrder", "parts must be listed in ascending order")
		}
	}

	var listed []listedPart
	u := s.uploads.get(uploadID)
	if u == nil {
		dir, err := s.requireStatelessUpload(ctx, uploadID)
		if err != nil {
			return err
		}
		if listed, err = s.statStagedParts(ctx, dir, &req); err != nil {
			return err
		}
		u = &upload{dir: dir}
	} else if listed, err = u.startComplete(&req); err != nil {
		return err
	}
	infoFrom(ctx).irods = target + " via " + u.dir

	partMD5s := make([]string, 0, len(listed))
	for _, p := range listed {
		partMD5s = append(partMD5s, p.md5)
	}
	finalETag, err := multipartETag(partMD5s)
	if err != nil {
		u.abandonComplete()
		return newError(http.StatusBadRequest, "InvalidPart", "part ETags must be the values UploadPart returned: "+err.Error())
	}

	// From here on the status is 200 and errors go in the body, as S3 does
	// for long-running Completes.
	kw := startKeepAlive(w)
	if err := s.finishUpload(ctx, u, listed, target); err != nil {
		u.abandonComplete()
		apiErr := toAPIError(ctx, err)
		infoFrom(ctx).errCode = apiErr.Code
		kw.finish(errorBody{Code: apiErr.Code, Message: apiErr.Message, Resource: r.URL.Path, RequestID: requestIDFrom(ctx)})
		return nil
	}
	s.uploads.remove(uploadID)
	kw.finish(completeMultipartUploadResult{Xmlns: s3Namespace, Location: r.URL.Path, Bucket: b.name, Key: key, ETag: finalETag})
	return nil
}

// statStagedParts checks a stateless upload's listed parts against the
// staged objects.
func (s *Server) statStagedParts(ctx context.Context, dir string, req *completeMultipartUpload) ([]listedPart, error) {
	listed := make([]listedPart, 0, len(req.Parts))
	for _, part := range req.Parts {
		e, err := s.cfg.Store.Stat(ctx, partPath(dir, part.PartNumber))
		if _, ok := errors.AsType[*store.NotFoundError](err); ok {
			return nil, newError(http.StatusBadRequest, "InvalidPart", fmt.Sprintf("part %d was not uploaded", part.PartNumber))
		}
		if err != nil {
			return nil, err
		}
		// A part's ETag is its MD5. iRODS may not have recorded the MD5 yet,
		// in which case the client's value can't be checked here.
		partMD5 := trimETag(part.ETag)
		if e.MD5 != "" && partMD5 != e.MD5 {
			return nil, newError(http.StatusBadRequest, "InvalidPart", fmt.Sprintf("part %d's ETag doesn't match", part.PartNumber))
		}
		listed = append(listed, listedPart{n: part.PartNumber, partRecord: partRecord{size: e.Size, md5: partMD5}})
	}
	return listed, nil
}

func (s *Server) abortMultipartUpload(w http.ResponseWriter, r *http.Request, uploadID string) error {
	dir, err := s.uploadDir(uploadID)
	if err != nil {
		return err
	}
	infoFrom(r.Context()).irods = dir
	if u := s.uploads.get(uploadID); u != nil {
		if err := s.abortUpload(r.Context(), uploadID, u); err != nil {
			return err
		}
	}
	if err := s.cfg.Store.RemoveDir(r.Context(), dir, true); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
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
		if !e.IsDir || !uploadIDPattern.MatchString(e.Name) {
			continue
		}
		// An upload this process knows about is stale when its parts stop
		// arriving; the collection's mtime doesn't change with in-place writes.
		if u := s.uploads.get(e.Name); u != nil {
			u.mu.Lock()
			idle := time.Since(u.lastUsed)
			u.mu.Unlock()
			if idle < maxAge || s.abortUpload(ctx, e.Name, u) != nil {
				continue
			}
		} else if time.Since(e.ModTime) < maxAge {
			continue
		}
		if err := s.cfg.Store.RemoveDir(ctx, e.Path, true); err != nil {
			slog.WarnContext(ctx, "removing a stale multipart upload failed; it will retry next time", "path", e.Path, "error", err)
			continue
		}
		slog.InfoContext(ctx, "removed a stale multipart upload", "path", e.Path, "created", e.ModTime)
	}
}
