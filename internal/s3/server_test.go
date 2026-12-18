package s3

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/cyverse-de/datastore-s3-proxy/internal/auth"
	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

const (
	home    = "/zone/home/user"
	staging = home + "/.datastore-s3-proxy"
)

// sigV4Auth stands in for the egress gateway and JWT check: it accepts any
// SigV4-signed request as actor "agent".
type sigV4Auth struct{}

func (sigV4Auth) Authenticate(r *http.Request) (*auth.Actor, error) {
	if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		return nil, &auth.Error{Reason: "unsigned"}
	}
	return &auth.Actor{Atespace: "u-test", Name: "agent"}, nil
}

type staticBuckets map[string]map[string]string

func (s staticBuckets) Buckets(actor string) (map[string]string, error) {
	return s[actor], nil
}

type fixture struct {
	mem    *store.Memory
	client *awss3.Client
	http   *http.Client
	url    string
	cfg    Config
	server atomic.Pointer[Server]
}

// restart replaces the server with a new one over the same store, which
// loses in-memory upload state as a process restart would.
func (f *fixture) restart() { f.server.Store(New(f.cfg)) }

func newFixture(t *testing.T, opts ...func(*Config)) *fixture {
	t.Helper()
	mem := store.NewMemory()
	mem.Put(home+"/reads/a.txt", []byte("hello, world"))
	mem.Put(home+"/reads/sub/b.txt", []byte("bee"))
	mem.Put(home+"/reads/sub/deeper/c.txt", []byte("sea"))
	mem.Put(home+"/single.txt", []byte("just one"))
	mem.Put(home+"/private/x.txt", []byte("no"))
	if err := mem.MakeDir(context.Background(), home+"/out"); err != nil {
		t.Fatal(err)
	}
	mem.Denied[home+"/private"] = true

	cfg := Config{
		Store: mem,
		Buckets: staticBuckets{"agent": {
			"reads":   home + "/reads",
			"single":  home + "/single.txt",
			"output":  home + "/out",
			"private": home + "/private",
			"missing": home + "/nope",
			"home":    home,
		}},
		Auth:              sigV4Auth{},
		User:              "user",
		Region:            "us-east-1",
		StagingRoot:       staging,
		MaxInPlaceUploads: 2,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	f := &fixture{mem: mem, cfg: cfg}
	f.restart()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.server.Load().ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	f.client = awss3.New(awss3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(srv.URL),
		UsePathStyle: true,
		HTTPClient:   srv.Client(),
		Credentials:  credentials.NewStaticCredentialsProvider("placeholder", "placeholder", ""),
	})
	f.http, f.url = srv.Client(), srv.URL
	return f
}

func errorCode(err error) string {
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
		return apiErr.ErrorCode()
	}
	return ""
}

func getBody(t *testing.T, f *fixture, bucket, key, rng string) []byte {
	t.Helper()
	in := &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
	if rng != "" {
		in.Range = aws.String(rng)
	}
	out, err := f.client.GetObject(context.Background(), in)
	if err != nil {
		t.Fatalf("GetObject %s/%s: %v", bucket, key, err)
	}
	defer out.Body.Close() //nolint:errcheck // test
	data, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestListBuckets(t *testing.T) {
	f := newFixture(t)
	out, err := f.client.ListBuckets(context.Background(), &awss3.ListBucketsInput{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, b := range out.Buckets {
		names = append(names, aws.ToString(b.Name))
	}
	want := []string{"home", "missing", "output", "private", "reads", "single"}
	if !slices.Equal(names, want) {
		t.Errorf("buckets = %v, want %v", names, want)
	}
}

func TestHeadBucket(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		bucket  string
		wantErr bool
	}{
		{"reads", false},
		{"single", false},
		{"missing", true},
		{"unmapped", true},
	}
	for _, tt := range tests {
		t.Run(tt.bucket, func(t *testing.T) {
			_, err := f.client.HeadBucket(context.Background(), &awss3.HeadBucketInput{Bucket: aws.String(tt.bucket)})
			if (err != nil) != tt.wantErr {
				t.Errorf("HeadBucket err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestGetObject(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		name, bucket, key, rng, want, wantCode string
	}{
		{name: "whole", bucket: "reads", key: "a.txt", want: "hello, world"},
		{name: "nested", bucket: "reads", key: "sub/b.txt", want: "bee"},
		{name: "range", bucket: "reads", key: "a.txt", rng: "bytes=7-11", want: "world"},
		{name: "suffix range", bucket: "reads", key: "a.txt", rng: "bytes=-5", want: "world"},
		{name: "file bucket", bucket: "single", key: "single.txt", want: "just one"},
		{name: "file bucket wrong key", bucket: "single", key: "other.txt", wantCode: "NoSuchKey"},
		{name: "missing", bucket: "reads", key: "nope.txt", wantCode: "NoSuchKey"},
		{name: "collection", bucket: "reads", key: "sub", wantCode: "NoSuchKey"},
		{name: "dot dot", bucket: "reads", key: "sub/../a.txt", wantCode: "InvalidArgument"},
		{name: "denied", bucket: "private", key: "x.txt", wantCode: "AccessDenied"},
		{name: "staging", bucket: "home", key: ".datastore-s3-proxy/anything", wantCode: "NoSuchKey"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := &awss3.GetObjectInput{Bucket: aws.String(tt.bucket), Key: aws.String(tt.key)}
			if tt.rng != "" {
				in.Range = aws.String(tt.rng)
			}
			out, err := f.client.GetObject(context.Background(), in)
			if tt.wantCode != "" {
				if code := errorCode(err); code != tt.wantCode {
					t.Fatalf("error code = %q (%v), want %q", code, err, tt.wantCode)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer out.Body.Close() //nolint:errcheck // test
			data, err := io.ReadAll(out.Body)
			if err != nil {
				t.Fatal(err)
			}
			if string(data) != tt.want {
				t.Errorf("body = %q, want %q", data, tt.want)
			}
		})
	}
}

func TestHeadObject(t *testing.T) {
	f := newFixture(t)
	out, err := f.client.HeadObject(context.Background(), &awss3.HeadObjectInput{Bucket: aws.String("reads"), Key: aws.String("a.txt")})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToInt64(out.ContentLength) != 12 || aws.ToString(out.ETag) == "" || out.LastModified == nil {
		t.Errorf("HeadObject = length %d, etag %q, modified %v", aws.ToInt64(out.ContentLength), aws.ToString(out.ETag), out.LastModified)
	}
}

// onlyReader hides Seek, which makes the SDK send an aws-chunked body with
// a trailing checksum instead of a checksum header.
type onlyReader struct{ io.Reader }

func TestPutObjectChecksums(t *testing.T) {
	f := newFixture(t)
	algorithms := []types.ChecksumAlgorithm{
		"", // the SDK's default
		types.ChecksumAlgorithmCrc32,
		types.ChecksumAlgorithmCrc32c,
		types.ChecksumAlgorithmCrc64nvme,
		types.ChecksumAlgorithmSha1,
		types.ChecksumAlgorithmSha256,
	}
	for _, algo := range algorithms {
		for _, streaming := range []bool{false, true} {
			name := fmt.Sprintf("%s streaming=%t", cmp.Or(string(algo), "default"), streaming)
			t.Run(name, func(t *testing.T) {
				data := bytes.Repeat([]byte(name), 10000)
				key := "put/" + name
				var body io.Reader = bytes.NewReader(data)
				if streaming {
					body = onlyReader{body}
				}
				_, err := f.client.PutObject(context.Background(), &awss3.PutObjectInput{
					Bucket:            aws.String("output"),
					Key:               aws.String(key),
					Body:              body,
					ContentLength:     aws.Int64(int64(len(data))),
					ChecksumAlgorithm: algo,
				})
				if err != nil {
					t.Fatal(err)
				}
				if got := getBody(t, f, "output", key, ""); !bytes.Equal(got, data) {
					t.Errorf("round trip returned %d bytes, want %d", len(got), len(data))
				}
			})
		}
	}
}

func TestPutObjectBadDigest(t *testing.T) {
	f := newFixture(t)
	req, err := http.NewRequest(http.MethodPut, f.url+"/output/bad.txt", strings.NewReader("data"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=placeholder")
	req.Header.Set("X-Amz-Checksum-Crc32", "AAAAAA==")
	resp, err := f.http.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close() //nolint:errcheck // test
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
	if _, ok := f.mem.Get(home + "/out/bad.txt"); ok {
		t.Error("a corrupt upload was left behind")
	}
}

func listKeys(t *testing.T, f *fixture, in *awss3.ListObjectsV2Input) (keys, prefixes []string) {
	t.Helper()
	p := awss3.NewListObjectsV2Paginator(f.client, in)
	for p.HasMorePages() {
		page, err := p.NextPage(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range page.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
		for _, cp := range page.CommonPrefixes {
			prefixes = append(prefixes, aws.ToString(cp.Prefix))
		}
	}
	return keys, prefixes
}

func TestListObjectsV2(t *testing.T) {
	f := newFixture(t)
	f.mem.Put(home+"/reads/with space+plus.txt", []byte("x"))
	tests := []struct {
		name         string
		bucket       string
		prefix       string
		delimiter    string
		maxKeys      int32
		wantKeys     []string
		wantPrefixes []string
	}{
		{name: "recursive", bucket: "reads", wantKeys: []string{"a.txt", "sub/b.txt", "sub/deeper/c.txt", "with space+plus.txt"}},
		{name: "paged", bucket: "reads", maxKeys: 1, wantKeys: []string{"a.txt", "sub/b.txt", "sub/deeper/c.txt", "with space+plus.txt"}},
		{name: "delimited", bucket: "reads", delimiter: "/", wantKeys: []string{"a.txt", "with space+plus.txt"}, wantPrefixes: []string{"sub/"}},
		{name: "delimited paged", bucket: "reads", delimiter: "/", maxKeys: 1, wantKeys: []string{"a.txt", "with space+plus.txt"}, wantPrefixes: []string{"sub/"}},
		{name: "prefix", bucket: "reads", prefix: "sub/", wantKeys: []string{"sub/b.txt", "sub/deeper/c.txt"}},
		{name: "partial name prefix", bucket: "reads", prefix: "sub/b", delimiter: "/", wantKeys: []string{"sub/b.txt"}},
		{name: "nested delimited", bucket: "reads", prefix: "sub/", delimiter: "/", wantKeys: []string{"sub/b.txt"}, wantPrefixes: []string{"sub/deeper/"}},
		{name: "other delimiter", bucket: "reads", delimiter: ".", wantPrefixes: []string{"a.", "sub/b.", "sub/deeper/c.", "with space+plus."}},
		{name: "missing prefix", bucket: "reads", prefix: "nope/", wantKeys: nil},
		{name: "file bucket", bucket: "single", wantKeys: []string{"single.txt"}},
		{name: "staging hidden", bucket: "home", prefix: ".irods", wantKeys: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := &awss3.ListObjectsV2Input{Bucket: aws.String(tt.bucket), Prefix: aws.String(tt.prefix)}
			if tt.delimiter != "" {
				in.Delimiter = aws.String(tt.delimiter)
			}
			if tt.maxKeys > 0 {
				in.MaxKeys = aws.Int32(tt.maxKeys)
			}
			keys, prefixes := listKeys(t, f, in)
			if !slices.Equal(keys, tt.wantKeys) {
				t.Errorf("keys = %q, want %q", keys, tt.wantKeys)
			}
			if !slices.Equal(prefixes, tt.wantPrefixes) {
				t.Errorf("prefixes = %q, want %q", prefixes, tt.wantPrefixes)
			}
		})
	}
}

func TestListObjectsV1(t *testing.T) {
	f := newFixture(t)
	var keys []string
	marker := ""
	for {
		out, err := f.client.ListObjects(context.Background(), &awss3.ListObjectsInput{
			Bucket: aws.String("reads"), Marker: aws.String(marker), MaxKeys: aws.Int32(2),
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range out.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		marker = aws.ToString(out.NextMarker)
	}
	want := []string{"a.txt", "sub/b.txt", "sub/deeper/c.txt"}
	if !slices.Equal(keys, want) {
		t.Errorf("keys = %q, want %q", keys, want)
	}
}

func TestDeleteObjects(t *testing.T) {
	f := newFixture(t)
	out, err := f.client.DeleteObjects(context.Background(), &awss3.DeleteObjectsInput{
		Bucket: aws.String("reads"),
		Delete: &types.Delete{Objects: []types.ObjectIdentifier{
			{Key: aws.String("a.txt")},
			{Key: aws.String("sub/b.txt")},
			{Key: aws.String("never-existed.txt")},
			{Key: aws.String("bad/../key")},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Deleted) != 3 || len(out.Errors) != 1 || aws.ToString(out.Errors[0].Code) != "InvalidArgument" {
		t.Errorf("deleted %d, errors %+v", len(out.Deleted), out.Errors)
	}
	want := []string{home + "/private/x.txt", home + "/reads/sub/deeper/c.txt", home + "/single.txt"}
	if got := f.mem.Paths(); !slices.Equal(got, want) {
		t.Errorf("remaining = %q, want %q", got, want)
	}
}

func TestDeleteObject(t *testing.T) {
	f := newFixture(t)
	for _, key := range []string{"a.txt", "a.txt"} {
		if _, err := f.client.DeleteObject(context.Background(), &awss3.DeleteObjectInput{Bucket: aws.String("reads"), Key: aws.String(key)}); err != nil {
			t.Fatalf("deleting %s: %v", key, err)
		}
	}
	if _, ok := f.mem.Get(home + "/reads/a.txt"); ok {
		t.Error("a.txt still exists")
	}
}

func TestCopyObject(t *testing.T) {
	f := newFixture(t)
	_, err := f.client.CopyObject(context.Background(), &awss3.CopyObjectInput{
		Bucket:     aws.String("output"),
		Key:        aws.String("copies/a copy.txt"),
		CopySource: aws.String("reads/a.txt"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := getBody(t, f, "output", "copies/a copy.txt", ""); string(got) != "hello, world" {
		t.Errorf("copy = %q", got)
	}
}

func TestFolderKeys(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	if _, err := f.client.PutObject(ctx, &awss3.PutObjectInput{Bucket: aws.String("output"), Key: aws.String("empty/"), Body: bytes.NewReader(nil)}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String("output"), Key: aws.String("empty/")}); err != nil {
		t.Fatal(err)
	}
	_, prefixes := listKeys(t, f, &awss3.ListObjectsV2Input{Bucket: aws.String("output"), Delimiter: aws.String("/")})
	if !slices.Equal(prefixes, []string{"empty/"}) {
		t.Errorf("prefixes = %q", prefixes)
	}
	f.mem.Put(home+"/out/full/x.txt", []byte("x"))
	if _, err := f.client.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: aws.String("output"), Key: aws.String("full/")}); err != nil {
		t.Fatalf("deleting a non-empty folder marker: %v", err)
	}
	if _, ok := f.mem.Get(home + "/out/full/x.txt"); !ok {
		t.Error("deleting a folder marker removed the keys under it")
	}
	if _, err := f.client.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: aws.String("output"), Key: aws.String("empty/")}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String("output"), Key: aws.String("empty/")}); err == nil {
		t.Error("folder still exists after delete")
	}
}

func TestMultipartUpload(t *testing.T) {
	f := newFixture(t)
	data := make([]byte, 12<<20+123)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	tm := transfermanager.New(f.client, func(o *transfermanager.Options) {
		o.PartSizeBytes = 5 << 20
		o.Concurrency = 3
	})
	if _, err := tm.UploadObject(context.Background(), &transfermanager.UploadObjectInput{
		Bucket: aws.String("output"),
		Key:    aws.String("big/file.bin"),
		Body:   bytes.NewReader(data),
	}); err != nil {
		t.Fatal(err)
	}
	if got := getBody(t, f, "output", "big/file.bin", ""); !bytes.Equal(got, data) {
		t.Errorf("multipart round trip returned %d bytes, want %d", len(got), len(data))
	}
	for _, p := range f.mem.Paths() {
		if strings.HasPrefix(p, staging) {
			t.Errorf("staging object left behind: %s", p)
		}
	}
}

func TestMultipartErrors(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	create, err := f.client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{Bucket: aws.String("output"), Key: aws.String("m.bin")})
	if err != nil {
		t.Fatal(err)
	}
	part, err := f.client.UploadPart(ctx, &awss3.UploadPartInput{
		Bucket: aws.String("output"), Key: aws.String("m.bin"), UploadId: create.UploadId,
		PartNumber: aws.Int32(2), Body: bytes.NewReader([]byte("two")),
	})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name     string
		uploadID string
		parts    []types.CompletedPart
		wantCode string
	}{
		{"unknown upload", strings.Repeat("0", 32), []types.CompletedPart{{PartNumber: aws.Int32(2), ETag: part.ETag}}, "NoSuchUpload"},
		{"malformed upload", "../../etc", []types.CompletedPart{{PartNumber: aws.Int32(2), ETag: part.ETag}}, "NoSuchUpload"},
		{"missing part", aws.ToString(create.UploadId), []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}}, "InvalidPart"},
		{"wrong etag", aws.ToString(create.UploadId), []types.CompletedPart{{PartNumber: aws.Int32(2), ETag: aws.String(`"x"`)}}, "InvalidPart"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
				Bucket: aws.String("output"), Key: aws.String("m.bin"), UploadId: aws.String(tt.uploadID),
				MultipartUpload: &types.CompletedMultipartUpload{Parts: tt.parts},
			})
			if code := errorCode(err); code != tt.wantCode {
				t.Errorf("error code = %q (%v), want %q", code, err, tt.wantCode)
			}
		})
	}

	if _, err := f.client.AbortMultipartUpload(ctx, &awss3.AbortMultipartUploadInput{
		Bucket: aws.String("output"), Key: aws.String("m.bin"), UploadId: create.UploadId,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.client.UploadPart(ctx, &awss3.UploadPartInput{
		Bucket: aws.String("output"), Key: aws.String("m.bin"), UploadId: create.UploadId,
		PartNumber: aws.Int32(1), Body: bytes.NewReader([]byte("one")),
	}); errorCode(err) != "NoSuchUpload" {
		t.Errorf("upload to an aborted upload: %v", err)
	}
}

func TestUnsupported(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	_, err := f.client.GetBucketVersioning(ctx, &awss3.GetBucketVersioningInput{Bucket: aws.String("reads")})
	if code := errorCode(err); code != "NotImplemented" {
		t.Errorf("GetBucketVersioning code = %q", code)
	}
	_, err = f.client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("newbucket")})
	if code := errorCode(err); code != "NotImplemented" {
		t.Errorf("CreateBucket code = %q", code)
	}
}

func TestRejectsUnauthenticated(t *testing.T) {
	f := newFixture(t)
	resp, err := f.http.Get(f.url + "/reads/a.txt")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close() //nolint:errcheck // test
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want 403", resp.StatusCode)
	}
}
