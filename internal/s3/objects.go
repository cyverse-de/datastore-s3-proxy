package s3

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/cyverse-de/datastore-s3-proxy/internal/auth"
	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

// emptyETag is S3's ETag for a zero-length object, used for folder markers.
const emptyETag = `"d41d8cd98f00b204e9800998ecf8427e"`

func isFolderKey(key string) bool { return strings.HasSuffix(key, "/") }

// statObject finds the entry a key names. A folder key ("dir/") names a
// collection; any other key names a data object.
func (s *Server) statObject(r *http.Request, b *bucket, key string) (*store.Entry, error) {
	p, err := b.objectPath(key)
	if err != nil {
		return nil, err
	}
	infoFrom(r.Context()).irods = p
	e, err := s.cfg.Store.Stat(r.Context(), p)
	if err != nil {
		return nil, err
	}
	if e.IsDir != isFolderKey(key) {
		return nil, errNoSuchKey()
	}
	return e, nil
}

func setObjectHeaders(w http.ResponseWriter, e *store.Entry) {
	h := w.Header()
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Accept-Ranges", "bytes")
	if e.IsDir {
		h.Set("ETag", emptyETag)
		h.Set("Content-Length", "0")
	} else {
		h.Set("ETag", etag(e))
		h.Set("Content-Length", strconv.FormatInt(e.Size, 10))
	}
	if !e.ModTime.IsZero() {
		h.Set("Last-Modified", e.ModTime.UTC().Format(http.TimeFormat))
	}
}

func (s *Server) headObject(w http.ResponseWriter, r *http.Request, b *bucket, key string) error {
	e, err := s.statObject(r, b, key)
	if err != nil {
		return err
	}
	setObjectHeaders(w, e)
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Server) getObject(w http.ResponseWriter, r *http.Request, b *bucket, key string) error {
	e, err := s.statObject(r, b, key)
	if err != nil {
		return err
	}
	if e.IsDir {
		setObjectHeaders(w, e)
		w.WriteHeader(http.StatusOK)
		return nil
	}

	f, err := s.cfg.Store.Open(r.Context(), e.Path)
	if err != nil {
		return err
	}
	defer func() {
		if err := f.Close(); err != nil {
			slog.Warn("closing a data object after a read failed; the iRODS connection may have dropped",
				"request_id", requestIDFrom(r.Context()), "path", e.Path, "error", err)
		}
	}()

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("ETag", etag(e))
	// ServeContent handles single and multiple ranges and the conditional
	// request headers.
	http.ServeContent(w, r, "", e.ModTime, f)
	return nil
}

func (s *Server) putObject(w http.ResponseWriter, r *http.Request, b *bucket, key string) error {
	p, err := b.objectPath(key)
	if err != nil {
		return err
	}
	infoFrom(r.Context()).irods = p

	body, err := newBody(r)
	if err != nil {
		return err
	}

	if isFolderKey(key) {
		n, err := io.Copy(io.Discard, body)
		if err != nil {
			return err
		}
		if n != 0 {
			return errInvalidArgument("a key ending in / names a folder and must have an empty body")
		}
		if err := s.cfg.Store.MakeDir(r.Context(), p); err != nil {
			return err
		}
		w.Header().Set("ETag", emptyETag)
		w.WriteHeader(http.StatusOK)
		return nil
	}

	return s.writeObjectResponse(w, r, p, body)
}

// writeObjectResponse stores body at p and replies with the new object's
// ETag and any checksum headers to echo.
func (s *Server) writeObjectResponse(w http.ResponseWriter, r *http.Request, p string, body *body) error {
	echo, err := s.writeObject(r, p, body)
	infoFrom(r.Context()).bytesIn = body.n
	if err != nil {
		return err
	}
	for name, values := range echo {
		w.Header()[name] = values
	}
	// iRODS records the same MD5 shortly afterwards, so later reads agree.
	w.Header().Set("ETag", quoteETag(body.MD5()))
	w.WriteHeader(http.StatusOK)
	return nil
}

// writeObject streams body into the data object at p. If the body turns out
// to be incomplete or corrupt the object is removed, so a failed upload
// never leaves bad data under the key.
func (s *Server) writeObject(r *http.Request, p string, body *body) (http.Header, error) {
	dst, err := s.cfg.Store.Create(r.Context(), p)
	if err != nil {
		return nil, err
	}
	_, err = io.Copy(dst, body)
	var echo http.Header
	if err == nil {
		echo, err = body.Verify()
	}
	if err != nil {
		if abortErr := dst.Abort(); abortErr != nil {
			slog.Error("removing a failed upload failed; a partial data object was left behind",
				"request_id", requestIDFrom(r.Context()), "path", p, "error", abortErr)
		}
		return nil, err
	}
	if err := dst.Commit(); err != nil {
		return nil, err
	}
	return echo, nil
}

func (s *Server) copyObject(w http.ResponseWriter, r *http.Request, actor *auth.Actor, b *bucket, key string) error {
	source, err := url.PathUnescape(r.Header.Get("X-Amz-Copy-Source"))
	if err != nil {
		return errInvalidArgument("x-amz-copy-source is not URL-encoded correctly")
	}
	source, _, _ = strings.Cut(source, "?")
	srcBucketName, srcKey, ok := strings.Cut(strings.TrimPrefix(source, "/"), "/")
	if !ok || srcKey == "" || isFolderKey(srcKey) || isFolderKey(key) {
		return errInvalidArgument("x-amz-copy-source must name an object as bucket/key")
	}

	srcBucket, err := s.bucket(r.Context(), actor, srcBucketName)
	if err != nil {
		return err
	}
	src, err := s.statObject(r, srcBucket, srcKey)
	if err != nil {
		return err
	}
	dst, err := b.objectPath(key)
	if err != nil {
		return err
	}
	infoFrom(r.Context()).irods = src.Path + " -> " + dst

	if err := s.cfg.Store.Copy(r.Context(), src.Path, dst); err != nil {
		return err
	}
	e, err := s.cfg.Store.Stat(r.Context(), dst)
	if err != nil {
		return err
	}
	// The copy has the source's content, so it has the source's MD5 even
	// before iRODS records one for it.
	e.MD5 = cmp.Or(e.MD5, src.MD5)
	writeXML(w, http.StatusOK, copyObjectResult{Xmlns: s3Namespace, LastModified: s3Time(e.ModTime), ETag: etag(e)})
	return nil
}

// removeKey deletes the object a key names. Data objects go to the iRODS
// trash so a mistaken delete can be recovered. Deleting a missing key
// succeeds, as in S3.
func (s *Server) removeKey(r *http.Request, b *bucket, key string) error {
	p, err := b.objectPath(key)
	if err != nil {
		if apiErr, ok := errors.AsType[*apiError](err); ok && apiErr.Code == "NoSuchKey" {
			return nil
		}
		return err
	}
	if isFolderKey(key) {
		// As in S3, deleting a folder marker leaves the keys under it, and
		// the folder stays implied by them.
		err := s.cfg.Store.RemoveDir(r.Context(), p, false)
		if _, ok := errors.AsType[*store.NotEmptyError](err); ok {
			return nil
		}
		return err
	}
	return s.cfg.Store.RemoveFile(r.Context(), p, true)
}

func (s *Server) deleteObject(w http.ResponseWriter, r *http.Request, b *bucket, key string) error {
	if p, err := b.objectPath(key); err == nil {
		infoFrom(r.Context()).irods = p
	}
	if err := s.removeKey(r, b, key); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// maxDeleteObjects is S3's limit on keys per DeleteObjects request.
const maxDeleteObjects = 1000

func (s *Server) deleteObjects(w http.ResponseWriter, r *http.Request, b *bucket) error {
	body, err := newBody(r)
	if err != nil {
		return err
	}
	var req deleteRequest
	if err := readXML(body, &req); err != nil {
		return err
	}
	if _, err := body.Verify(); err != nil {
		return err
	}
	if len(req.Objects) > maxDeleteObjects {
		return errInvalidArgument(fmt.Sprintf("at most %d keys may be deleted per request", maxDeleteObjects))
	}
	infoFrom(r.Context()).irods = fmt.Sprintf("%s (%d keys)", b.root, len(req.Objects))

	result := deleteResult{Xmlns: s3Namespace}
	for _, obj := range req.Objects {
		if err := s.removeKey(r, b, obj.Key); err != nil {
			apiErr := toAPIError(r.Context(), err)
			result.Errors = append(result.Errors, deleteError{Key: obj.Key, Code: apiErr.Code, Message: apiErr.Message})
			continue
		}
		if !req.Quiet {
			result.Deleted = append(result.Deleted, deletedObject{Key: obj.Key})
		}
	}
	writeXML(w, http.StatusOK, result)
	return nil
}
