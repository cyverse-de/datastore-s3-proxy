// Package s3 serves a subset of the S3 API on top of a Store.
package s3

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/cyverse-de/datastore-s3-proxy/internal/auth"
	"github.com/cyverse-de/datastore-s3-proxy/internal/bucketmap"
	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

// HealthPath can't collide with a bucket because "-" isn't a valid bucket name.
const HealthPath = "/-/healthz"

// Config configures a Server.
type Config struct {
	Store   store.Store
	Buckets bucketmap.Source
	Auth    auth.Authenticator
	// User is the DE user the proxy acts for; it's only used in logs.
	User   string
	Region string
	// StagingRoot is the collection that holds in-progress multipart
	// uploads. It's hidden from listings.
	StagingRoot string
	// MaxInPlaceUploads caps the multipart uploads writing parts in place at
	// once; each holds an iRODS connection. 0 stages every part.
	MaxInPlaceUploads int
}

// Server is an http.Handler for the S3 API.
type Server struct {
	cfg Config
	// rootIsFile caches whether each bucket root is a data object, since a
	// root doesn't change type while an analysis runs.
	rootIsFile sync.Map
	uploads    *uploadTable
}

// New returns a Server.
func New(cfg Config) *Server {
	return &Server{cfg: cfg, uploads: newUploadTable(cfg.MaxInPlaceUploads)}
}

type ctxKey int

const infoKey ctxKey = iota

// requestInfo collects what the audit log records about a request.
type requestInfo struct {
	id      string
	actor   string
	op      string
	irods   string
	errCode string
	bytesIn int64
}

func infoFrom(ctx context.Context) *requestInfo {
	if info, ok := ctx.Value(infoKey).(*requestInfo); ok {
		return info
	}
	return &requestInfo{}
}

func requestIDFrom(ctx context.Context) string { return infoFrom(ctx).id }

// randomHex returns n random bytes as lowercase hex.
func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b) //nolint:errcheck // crypto/rand.Read never returns an error
	return hex.EncodeToString(b)
}

func newRequestID() string { return strings.ToUpper(randomHex(8)) }

// recorder captures the status and byte count for the audit log.
type recorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(b)
	r.bytes += int64(n)
	return n, err
}

func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// ServeHTTP authenticates the request, routes it to an S3 operation and
// writes an audit log line when it finishes.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == HealthPath {
		w.WriteHeader(http.StatusOK)
		return
	}

	start := time.Now()
	info := &requestInfo{id: newRequestID()}
	r = r.WithContext(context.WithValue(r.Context(), infoKey, info))
	rec := &recorder{ResponseWriter: w}
	rec.Header().Set("X-Amz-Request-Id", info.id)

	defer func() {
		slog.Info("request",
			"request_id", info.id,
			"user", s.cfg.User,
			"actor", info.actor,
			"op", info.op,
			"method", r.Method,
			"path", r.URL.Path,
			"irods_path", info.irods,
			"status", rec.status,
			"error", info.errCode,
			"bytes_in", info.bytesIn,
			"bytes_out", rec.bytes,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	actor, err := s.cfg.Auth.Authenticate(r)
	if err != nil {
		info.op = "Authenticate"
		writeError(rec, r, err)
		return
	}
	info.actor = actor.Atespace + "/" + actor.Name

	if err := s.route(rec, r, actor); err != nil {
		writeError(rec, r, err)
	}
}

// unsupportedSubresources are query parameters that select S3 features the
// proxy doesn't implement.
var unsupportedSubresources = []string{
	"accelerate", "acl", "analytics", "attributes", "cors", "encryption",
	"intelligent-tiering", "inventory", "legal-hold", "lifecycle", "logging",
	"metrics", "notification", "object-lock", "ownershipControls", "policy",
	"policyStatus", "publicAccessBlock", "replication", "requestPayment",
	"restore", "retention", "select", "tagging", "torrent", "versioning",
	"versions", "website",
}

// operation names the S3 operation a request asks for, or returns an error
// for operations the proxy doesn't support.
func operation(r *http.Request, bucketName, key string) (string, error) {
	q := r.URL.Query()
	for _, sub := range unsupportedSubresources {
		if q.Has(sub) {
			return "Unsupported", errNotImplemented("the " + sub + " subresource")
		}
	}
	copySource := r.Header.Get("X-Amz-Copy-Source") != ""

	switch {
	case bucketName == "" && r.Method == http.MethodGet:
		return "ListBuckets", nil
	case bucketName == "":
		return "Unsupported", errNotImplemented(r.Method + " on the service")

	case key == "" && r.Method == http.MethodPut:
		return "CreateBucket", errNotImplemented("creating buckets")
	case key == "" && r.Method == http.MethodDelete:
		return "DeleteBucket", errNotImplemented("deleting buckets")
	case key == "" && r.Method == http.MethodHead:
		return "HeadBucket", nil
	case key == "" && r.Method == http.MethodGet && q.Has("location"):
		return "GetBucketLocation", nil
	case key == "" && r.Method == http.MethodGet && q.Has("uploads"):
		return "ListMultipartUploads", errNotImplemented("listing multipart uploads")
	case key == "" && r.Method == http.MethodGet:
		return "ListObjects", nil
	case key == "" && r.Method == http.MethodPost && q.Has("delete"):
		return "DeleteObjects", nil
	case key == "":
		return "Unsupported", errNotImplemented(r.Method + " on a bucket")

	case r.Method == http.MethodGet && q.Has("uploadId"):
		return "ListParts", errNotImplemented("listing parts")
	case r.Method == http.MethodGet:
		return "GetObject", nil
	case r.Method == http.MethodHead:
		return "HeadObject", nil
	case r.Method == http.MethodPut && q.Has("partNumber") && copySource:
		return "UploadPartCopy", errNotImplemented("copying parts")
	case r.Method == http.MethodPut && q.Has("partNumber"):
		return "UploadPart", nil
	case r.Method == http.MethodPut && copySource:
		return "CopyObject", nil
	case r.Method == http.MethodPut:
		return "PutObject", nil
	case r.Method == http.MethodPost && q.Has("uploads"):
		return "CreateMultipartUpload", nil
	case r.Method == http.MethodPost && q.Has("uploadId"):
		return "CompleteMultipartUpload", nil
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		return "AbortMultipartUpload", nil
	case r.Method == http.MethodDelete:
		return "DeleteObject", nil
	}
	return "Unsupported", errNotImplemented(r.Method + " on an object")
}

func (s *Server) route(w http.ResponseWriter, r *http.Request, actor *auth.Actor) error {
	bucketName, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	op, err := operation(r, bucketName, key)
	infoFrom(r.Context()).op = op
	if err != nil {
		return err
	}
	if op == "ListBuckets" {
		return s.listBuckets(w, r, actor)
	}

	b, err := s.bucket(r.Context(), actor, bucketName)
	if err != nil {
		return err
	}
	q := r.URL.Query()
	switch op {
	case "HeadBucket":
		w.Header().Set("X-Amz-Bucket-Region", s.cfg.Region)
		w.WriteHeader(http.StatusOK)
		return nil
	case "GetBucketLocation":
		writeXML(w, http.StatusOK, locationConstraint{Xmlns: s3Namespace, Region: s.cfg.Region})
		return nil
	case "ListObjects":
		return s.listObjects(w, r, b)
	case "DeleteObjects":
		return s.deleteObjects(w, r, b)
	case "GetObject":
		return s.getObject(w, r, b, key)
	case "HeadObject":
		return s.headObject(w, r, b, key)
	case "UploadPart":
		return s.uploadPart(w, r, q.Get("uploadId"), q.Get("partNumber"))
	case "CopyObject":
		return s.copyObject(w, r, actor, b, key)
	case "PutObject":
		return s.putObject(w, r, b, key)
	case "CreateMultipartUpload":
		return s.createMultipartUpload(w, r, b, key)
	case "CompleteMultipartUpload":
		return s.completeMultipartUpload(w, r, b, key, q.Get("uploadId"))
	case "AbortMultipartUpload":
		return s.abortMultipartUpload(w, r, q.Get("uploadId"))
	case "DeleteObject":
		return s.deleteObject(w, r, b, key)
	}
	return errNotImplemented(op)
}

// bucket resolves one of the actor's buckets.
func (s *Server) bucket(ctx context.Context, actor *auth.Actor, name string) (*bucket, error) {
	buckets, err := s.cfg.Buckets.Buckets(actor.Name)
	if err != nil {
		return nil, err
	}
	root, ok := buckets[name]
	if !ok {
		return nil, errNoSuchBucket(name)
	}

	isFile, ok := s.rootIsFile.Load(root)
	if !ok {
		e, err := s.cfg.Store.Stat(ctx, root)
		if err != nil {
			if _, notFound := errors.AsType[*store.NotFoundError](err); notFound {
				return nil, errNoSuchBucket(name)
			}
			return nil, err
		}
		isFile = !e.IsDir
		s.rootIsFile.Store(root, isFile)
	}
	return &bucket{name: name, root: root, file: isFile.(bool)}, nil
}

func (s *Server) listBuckets(w http.ResponseWriter, r *http.Request, actor *auth.Actor) error {
	buckets, err := s.cfg.Buckets.Buckets(actor.Name)
	if err != nil {
		return err
	}
	result := listAllMyBucketsResult{
		Xmlns: s3Namespace,
		Owner: owner{ID: s.cfg.User, DisplayName: s.cfg.User},
	}
	result.Buckets = make([]bucketInfo, 0, len(buckets))
	created := s3Time(time.Unix(0, 0))
	for _, name := range bucketmap.Names(buckets) {
		result.Buckets = append(result.Buckets, bucketInfo{Name: name, CreationDate: created})
	}
	writeXML(w, http.StatusOK, result)
	return nil
}

// hidden reports whether p is proxy bookkeeping that listings must skip.
func (s *Server) hidden(p string) bool {
	return p == s.cfg.StagingRoot || strings.HasPrefix(p, s.cfg.StagingRoot+"/")
}
