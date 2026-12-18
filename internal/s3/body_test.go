package s3

import (
	"encoding/base64"
	"errors"
	"hash/crc32"
	"hash/crc64"
	"io"
	"net/http"
	"strings"
	"testing"
)

func crc32Header(s string) string {
	h := crc32.NewIEEE()
	h.Write([]byte(s))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func TestCRC64NVMECheckValue(t *testing.T) {
	// The CRC-64/NVME catalogue check value.
	if got := crc64.Checksum([]byte("123456789"), crc64NVMETable); got != 0xae8b14860a799888 {
		t.Errorf("CRC-64/NVME check = %#x", got)
	}
}

func TestBody(t *testing.T) {
	sig := ";chunk-signature=" + strings.Repeat("a", 64)
	tests := []struct {
		name     string
		headers  map[string]string
		body     string
		want     string
		wantCode string
	}{
		{
			name: "plain",
			body: "hello",
			want: "hello",
		},
		{
			name:    "plain with crc32 header",
			headers: map[string]string{"X-Amz-Checksum-Crc32": crc32Header("hello")},
			body:    "hello",
			want:    "hello",
		},
		{
			name:     "plain with wrong crc32",
			headers:  map[string]string{"X-Amz-Checksum-Crc32": crc32Header("other")},
			body:     "hello",
			wantCode: "BadDigest",
		},
		{
			name:    "plain with payload sha256",
			headers: map[string]string{"X-Amz-Content-Sha256": "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"},
			body:    "hello",
			want:    "hello",
		},
		{
			name:     "plain with wrong payload sha256",
			headers:  map[string]string{"X-Amz-Content-Sha256": strings.Repeat("0", 64)},
			body:     "hello",
			wantCode: "BadDigest",
		},
		{
			name:    "content-md5",
			headers: map[string]string{"Content-Md5": "XUFAKrxLKna5cZ2REBfFkg=="},
			body:    "hello",
			want:    "hello",
		},
		{
			name: "signed chunks",
			headers: map[string]string{
				"X-Amz-Content-Sha256":         "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
				"X-Amz-Decoded-Content-Length": "11",
			},
			body: "5" + sig + "\r\nhello\r\n6" + sig + "\r\n world\r\n0" + sig + "\r\n\r\n",
			want: "hello world",
		},
		{
			name: "unsigned chunks with trailer",
			headers: map[string]string{
				"X-Amz-Content-Sha256":         "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
				"Content-Encoding":             "aws-chunked",
				"X-Amz-Trailer":                "x-amz-checksum-crc32",
				"X-Amz-Decoded-Content-Length": "5",
			},
			body: "5\r\nhello\r\n0\r\nx-amz-checksum-crc32:" + crc32Header("hello") + "\r\n\r\n",
			want: "hello",
		},
		{
			name: "signed chunks with trailer and trailer signature",
			headers: map[string]string{
				"X-Amz-Content-Sha256": "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
				"X-Amz-Trailer":        "x-amz-checksum-crc32",
			},
			body: "5" + sig + "\r\nhello\r\n0" + sig + "\r\nx-amz-checksum-crc32:" + crc32Header("hello") +
				"\r\nx-amz-trailer-signature:" + strings.Repeat("b", 64) + "\r\n\r\n",
			want: "hello",
		},
		{
			name: "trailer without final blank line",
			headers: map[string]string{
				"Content-Encoding": "aws-chunked",
				"X-Amz-Trailer":    "x-amz-checksum-crc32",
			},
			body: "5\r\nhello\r\n0\r\nx-amz-checksum-crc32:" + crc32Header("hello") + "\r\n",
			want: "hello",
		},
		{
			name: "wrong trailer checksum",
			headers: map[string]string{
				"Content-Encoding": "aws-chunked",
				"X-Amz-Trailer":    "x-amz-checksum-crc32",
			},
			body:     "5\r\nhello\r\n0\r\nx-amz-checksum-crc32:" + crc32Header("other") + "\r\n\r\n",
			wantCode: "BadDigest",
		},
		{
			name: "missing declared trailer",
			headers: map[string]string{
				"Content-Encoding": "aws-chunked",
				"X-Amz-Trailer":    "x-amz-checksum-crc32",
			},
			body:     "5\r\nhello\r\n0\r\n\r\n",
			wantCode: "InvalidArgument",
		},
		{
			name: "decoded length mismatch",
			headers: map[string]string{
				"Content-Encoding":             "aws-chunked",
				"X-Amz-Decoded-Content-Length": "6",
			},
			body:     "5\r\nhello\r\n0\r\n\r\n",
			wantCode: "IncompleteBody",
		},
		{
			name:     "truncated chunk",
			headers:  map[string]string{"Content-Encoding": "aws-chunked"},
			body:     "a\r\nhello",
			wantCode: "IncompleteBody",
		},
		{
			name:     "bad chunk size",
			headers:  map[string]string{"Content-Encoding": "aws-chunked"},
			body:     "zz\r\nhello\r\n",
			wantCode: "IncompleteBody",
		},
		{
			name:     "missing chunk terminator",
			headers:  map[string]string{"Content-Encoding": "aws-chunked"},
			body:     "5\r\nhelloX\r\n0\r\n\r\n",
			wantCode: "IncompleteBody",
		},
		{
			name:     "unsupported trailer",
			headers:  map[string]string{"Content-Encoding": "aws-chunked", "X-Amz-Trailer": "x-amz-meta-foo"},
			body:     "0\r\n\r\n",
			wantCode: "InvalidArgument",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := http.NewRequest(http.MethodPut, "/b/k", strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range tt.headers {
				r.Header.Set(k, v)
			}

			got, err := func() (string, error) {
				b, err := newBody(r)
				if err != nil {
					return "", err
				}
				data, err := io.ReadAll(b)
				if err != nil {
					return "", err
				}
				_, err = b.Verify()
				return string(data), err
			}()

			if tt.wantCode != "" {
				apiErr, ok := errors.AsType[*apiError](err)
				if !ok || apiErr.Code != tt.wantCode {
					t.Fatalf("error = %v, want code %s", err, tt.wantCode)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("body = %q, want %q", got, tt.want)
			}
		})
	}
}
