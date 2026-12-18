package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const partSize = 1000

func partData(n, size int) []byte { return bytes.Repeat([]byte{byte('a' + n)}, size) }

// mpu drives one multipart upload against a fixture.
type mpu struct {
	t      *testing.T
	f      *fixture
	key    string
	id     *string
	etags  map[int]*string
	sizes  map[int]int
	stamps map[int]byte
}

func startUpload(t *testing.T, f *fixture, key string) *mpu {
	t.Helper()
	out, err := f.client.CreateMultipartUpload(context.Background(), &awss3.CreateMultipartUploadInput{Bucket: aws.String("output"), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	return &mpu{t: t, f: f, key: key, id: out.UploadId, etags: map[int]*string{}, sizes: map[int]int{}, stamps: map[int]byte{}}
}

func (m *mpu) dir() string { return staging + "/" + aws.ToString(m.id) }

func (m *mpu) putErr(n, size int, stamp byte) error {
	out, err := m.f.client.UploadPart(context.Background(), &awss3.UploadPartInput{
		Bucket: aws.String("output"), Key: aws.String(m.key), UploadId: m.id,
		PartNumber: aws.Int32(int32(n)), Body: bytes.NewReader(bytes.Repeat([]byte{stamp}, size)),
	})
	if err == nil {
		m.etags[n], m.sizes[n], m.stamps[n] = out.ETag, size, stamp
	}
	return err
}

func (m *mpu) put(n, size int) {
	m.t.Helper()
	if err := m.putErr(n, size, byte('a'+n)); err != nil {
		m.t.Fatalf("part %d: %v", n, err)
	}
}

// putUnsized sends a part with no Content-Length, as a chunked request.
func (m *mpu) putUnsized(n, size int) {
	m.t.Helper()
	data := partData(n, size)
	url := fmt.Sprintf("%s/output/%s?partNumber=%d&uploadId=%s", m.f.url, m.key, n, aws.ToString(m.id))
	req, err := http.NewRequest(http.MethodPut, url, io.MultiReader(bytes.NewReader(data)))
	if err != nil {
		m.t.Fatal(err)
	}
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 test")
	resp, err := m.f.http.Do(req)
	if err != nil {
		m.t.Fatal(err)
	}
	resp.Body.Close() //nolint:errcheck // test
	if resp.StatusCode != http.StatusOK {
		m.t.Fatalf("unsized part %d: status %d", n, resp.StatusCode)
	}
	etag := resp.Header.Get("ETag")
	m.etags[n], m.sizes[n], m.stamps[n] = &etag, size, byte('a'+n)
}

// staged lists the part numbers stored as their own objects.
func (m *mpu) staged() []int {
	var parts []int
	for _, p := range m.f.mem.Paths() {
		var n int
		if _, err := fmt.Sscanf(strings.TrimPrefix(p, m.dir()+"/"), "part-%05d", &n); err == nil {
			parts = append(parts, n)
		}
	}
	slices.Sort(parts)
	return parts
}

func (m *mpu) completeErr(parts ...int) error {
	completed := make([]types.CompletedPart, 0, len(parts))
	for _, n := range parts {
		completed = append(completed, types.CompletedPart{PartNumber: aws.Int32(int32(n)), ETag: m.etags[n]})
	}
	_, err := m.f.client.CompleteMultipartUpload(context.Background(), &awss3.CompleteMultipartUploadInput{
		Bucket: aws.String("output"), Key: aws.String(m.key), UploadId: m.id,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	})
	return err
}

// complete finishes the upload and checks the object and cleanup.
func (m *mpu) complete(parts ...int) {
	m.t.Helper()
	if err := m.completeErr(parts...); err != nil {
		m.t.Fatalf("complete: %v", err)
	}
	var want []byte
	for _, n := range parts {
		want = append(want, bytes.Repeat([]byte{m.stamps[n]}, m.sizes[n])...)
	}
	if got := getBody(m.t, m.f, "output", m.key, ""); !bytes.Equal(got, want) {
		m.t.Errorf("object is %d bytes starting %q, want %d bytes starting %q", len(got), got[:min(8, len(got))], len(want), want[:min(8, len(want))])
	}
	for _, p := range m.f.mem.Paths() {
		if strings.HasPrefix(p, m.dir()) {
			m.t.Errorf("staging object left behind: %s", p)
		}
	}
}

func TestMultipartPlacement(t *testing.T) {
	tests := []struct {
		name       string
		maxInPlace int
		run        func(m *mpu)
		wantStaged []int
		complete   []int
	}{
		{
			name:     "uniform parts in order go in place",
			run:      func(m *mpu) { m.put(1, partSize); m.put(2, partSize); m.put(3, partSize/3) },
			complete: []int{1, 2, 3},
		},
		{
			name:     "a later part arriving first sets the size",
			run:      func(m *mpu) { m.put(3, partSize/3); m.put(2, partSize); m.put(1, partSize) },
			complete: []int{1, 2, 3},
			// Part 3 set a part size of 333, so the full-size parts don't fit.
			wantStaged: []int{1, 2},
		},
		{
			name:       "a staged part is copied into a uniform layout",
			run:        func(m *mpu) { m.put(2, partSize); m.putUnsized(1, partSize); m.put(3, 10) },
			wantStaged: []int{1},
			complete:   []int{1, 2, 3},
		},
		{
			name:     "non-uniform sizes are joined from their ranges",
			run:      func(m *mpu) { m.put(1, partSize); m.put(2, partSize/2); m.put(3, partSize) },
			complete: []int{1, 2, 3},
		},
		{
			name:     "a part beyond the completed ones is left out",
			run:      func(m *mpu) { m.put(1, partSize); m.put(2, partSize); m.put(3, partSize) },
			complete: []int{1, 2},
		},
		{
			name: "a re-uploaded part replaces the first copy",
			run: func(m *mpu) {
				m.put(1, partSize)
				if err := m.putErr(2, partSize, 'x'); err != nil {
					m.t.Fatal(err)
				}
				m.put(2, partSize)
			},
			complete: []int{1, 2},
		},
		{
			name:       "with in-place writes off every part is staged",
			maxInPlace: -1,
			run:        func(m *mpu) { m.put(1, partSize); m.put(2, 5) },
			wantStaged: []int{1, 2},
			complete:   []int{1, 2},
		},
		{
			name: "parts after the writer goes idle are staged",
			run: func(m *mpu) {
				m.put(1, partSize)
				m.f.server.Load().CloseIdleWriters(context.Background(), 0)
				m.put(2, partSize)
			},
			wantStaged: []int{2},
			complete:   []int{1, 2},
		},
		{
			name:       "an upload with only staged parts survives a restart",
			maxInPlace: -1,
			run:        func(m *mpu) { m.put(1, partSize); m.f.restart(); m.put(2, 7) },
			wantStaged: []int{1, 2},
			complete:   []int{1, 2},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, func(c *Config) {
				if tt.maxInPlace != 0 {
					c.MaxInPlaceUploads = max(0, tt.maxInPlace)
				}
			})
			m := startUpload(t, f, "obj.bin")
			tt.run(m)
			if got := m.staged(); !slices.Equal(got, tt.wantStaged) {
				t.Errorf("staged parts = %v, want %v", got, tt.wantStaged)
			}
			m.complete(tt.complete...)
		})
	}
}

func TestMultipartInPlaceLifecycle(t *testing.T) {
	ctx := context.Background()

	t.Run("an in-place upload is lost on restart", func(t *testing.T) {
		f := newFixture(t)
		m := startUpload(t, f, "obj.bin")
		m.put(1, partSize)
		f.restart()
		if err := m.putErr(2, partSize, 'b'); errorCode(err) != "NoSuchUpload" {
			t.Errorf("part after restart: %v, want NoSuchUpload", err)
		}
		if paths := f.mem.Paths(); slices.ContainsFunc(paths, func(p string) bool { return strings.HasPrefix(p, m.dir()) }) {
			t.Errorf("the lost upload's objects remain: %v", paths)
		}
	})

	t.Run("abort removes the in-place object", func(t *testing.T) {
		f := newFixture(t)
		m := startUpload(t, f, "obj.bin")
		m.put(1, partSize)
		if _, err := f.client.AbortMultipartUpload(ctx, &awss3.AbortMultipartUploadInput{
			Bucket: aws.String("output"), Key: aws.String(m.key), UploadId: m.id,
		}); err != nil {
			t.Fatal(err)
		}
		if paths := f.mem.Paths(); slices.ContainsFunc(paths, func(p string) bool { return strings.HasPrefix(p, m.dir()) }) {
			t.Errorf("aborted upload's objects remain: %v", paths)
		}
		if err := m.putErr(2, partSize, 'b'); errorCode(err) != "NoSuchUpload" {
			t.Errorf("part after abort: %v, want NoSuchUpload", err)
		}
	})

	t.Run("the writer cap stages the extra uploads", func(t *testing.T) {
		f := newFixture(t, func(c *Config) { c.MaxInPlaceUploads = 1 })
		first, second := startUpload(t, f, "one.bin"), startUpload(t, f, "two.bin")
		first.put(1, partSize)
		second.put(1, partSize)
		if got := second.staged(); !slices.Equal(got, []int{1}) {
			t.Errorf("second upload's staged parts = %v, want [1]", got)
		}
		first.complete(1)
		// Completing the first upload frees its writer for new uploads.
		third := startUpload(t, f, "three.bin")
		third.put(1, partSize)
		if got := third.staged(); len(got) != 0 {
			t.Errorf("third upload's staged parts = %v, want none", got)
		}
		second.complete(1)
		third.complete(1)
	})

	t.Run("a failed complete can be retried", func(t *testing.T) {
		f := newFixture(t)
		m := startUpload(t, f, "obj.bin")
		m.put(1, partSize)
		m.put(2, partSize)
		if err := m.completeErr(1, 3); errorCode(err) != "InvalidPart" {
			t.Fatalf("complete with a missing part: %v, want InvalidPart", err)
		}
		m.complete(1, 2)
	})

	t.Run("the sweep aborts uploads whose parts stopped", func(t *testing.T) {
		f := newFixture(t)
		m := startUpload(t, f, "obj.bin")
		m.put(1, partSize)
		f.server.Load().SweepStaleUploads(ctx, 0)
		if paths := f.mem.Paths(); slices.ContainsFunc(paths, func(p string) bool { return strings.HasPrefix(p, m.dir()) }) {
			t.Errorf("swept upload's objects remain: %v", paths)
		}
	})
}
