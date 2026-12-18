package s3

import (
	"bufio"
	"bytes"
	"crypto/md5"  //nolint:gosec // Content-MD5 is part of the S3 protocol, not a security control.
	"crypto/sha1" //nolint:gosec // x-amz-checksum-sha1 is part of the S3 protocol, not a security control.
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// maxChunkLine bounds an aws-chunked chunk header or trailer line.
const maxChunkLine = 4096

// crc64NVMETable uses the CRC-64/NVME polynomial, in the reversed form hash/crc64 expects.
var crc64NVMETable = crc64.MakeTable(0x9a6c9329ac4bc9b5)

// checksumAlgorithms are the x-amz-checksum-<name> algorithms the proxy checks.
var checksumAlgorithms = map[string]func() hash.Hash{
	"crc32":     func() hash.Hash { return crc32.NewIEEE() },
	"crc32c":    func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.Castagnoli)) },
	"crc64nvme": func() hash.Hash { return crc64.New(crc64NVMETable) },
	"sha1":      sha1.New,
	"sha256":    sha256.New,
}

type check struct {
	name     string // response header to echo, or "" for none
	hash     hash.Hash
	expected string // encoded digest; filled from a trailer when empty
	encode   func([]byte) string
}

// body decodes an upload's request body and checks it against every
// checksum the client sent. Read it to EOF, then call Verify.
type body struct {
	src     io.Reader
	chunked *chunkedReader
	checks  []*check
	trailer []string // checksum algorithms whose value arrives in a trailer
	wantLen int64
	n       int64
	md5     hash.Hash // always computed, for the ETag
}

func newBody(r *http.Request) (*body, error) {
	b := &body{src: r.Body, wantLen: r.ContentLength, md5: md5.New()} //nolint:gosec // S3 ETags are MD5s

	contentSHA := r.Header.Get("X-Amz-Content-Sha256")
	if strings.HasPrefix(contentSHA, "STREAMING-") || hasToken(r.Header.Get("Content-Encoding"), "aws-chunked") {
		b.chunked = newChunkedReader(r.Body)
		b.src = b.chunked
		b.wantLen = -1
		if v := r.Header.Get("X-Amz-Decoded-Content-Length"); v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n < 0 {
				return nil, errInvalidArgument("invalid x-amz-decoded-content-length " + strconv.Quote(v))
			}
			b.wantLen = n
		}
	} else if len(contentSHA) == sha256.Size*2 {
		b.checks = append(b.checks, &check{hash: sha256.New(), expected: strings.ToLower(contentSHA), encode: hex.EncodeToString})
	}

	if v := r.Header.Get("Content-Md5"); v != "" {
		b.checks = append(b.checks, &check{hash: md5.New(), expected: v, encode: base64.StdEncoding.EncodeToString}) //nolint:gosec // see import
	}

	for name, newHash := range checksumAlgorithms {
		header := "X-Amz-Checksum-" + name
		if v := r.Header.Get(header); v != "" {
			b.checks = append(b.checks, &check{name: header, hash: newHash(), expected: v, encode: base64.StdEncoding.EncodeToString})
		}
	}

	for _, t := range strings.Split(r.Header.Get("X-Amz-Trailer"), ",") {
		t = strings.ToLower(strings.TrimSpace(t))
		if t == "" {
			continue
		}
		name, ok := strings.CutPrefix(t, "x-amz-checksum-")
		newHash := checksumAlgorithms[name]
		if !ok || newHash == nil {
			return nil, errInvalidArgument("unsupported trailer " + strconv.Quote(t))
		}
		if b.chunked == nil {
			return nil, errInvalidArgument("x-amz-trailer requires an aws-chunked body")
		}
		b.checks = append(b.checks, &check{name: http.CanonicalHeaderKey(t), hash: newHash(), encode: base64.StdEncoding.EncodeToString})
		b.trailer = append(b.trailer, t)
	}
	return b, nil
}

func hasToken(header, token string) bool {
	for _, t := range strings.Split(header, ",") {
		if strings.EqualFold(strings.TrimSpace(t), token) {
			return true
		}
	}
	return false
}

func (b *body) Read(p []byte) (int, error) {
	n, err := b.src.Read(p)
	if n > 0 {
		b.n += int64(n)
		b.md5.Write(p[:n])
		for _, c := range b.checks {
			c.hash.Write(p[:n])
		}
	}
	return n, err
}

// MD5 returns the hex MD5 of everything read so far.
func (b *body) MD5() string { return hex.EncodeToString(b.md5.Sum(nil)) }

// Verify checks the body's length and checksums once it has been read to
// EOF. It returns the checksum headers to echo in the response.
func (b *body) Verify() (http.Header, error) {
	if b.wantLen >= 0 && b.n != b.wantLen {
		return nil, newError(http.StatusBadRequest, "IncompleteBody",
			fmt.Sprintf("received %d bytes, expected %d", b.n, b.wantLen))
	}
	if b.chunked != nil {
		for _, t := range b.trailer {
			v, ok := b.chunked.trailers[t]
			if !ok {
				return nil, errInvalidArgument("declared trailer " + t + " was not sent")
			}
			for _, c := range b.checks {
				if strings.EqualFold(c.name, t) {
					c.expected = v
				}
			}
		}
	}

	echo := http.Header{}
	for _, c := range b.checks {
		got := c.encode(c.hash.Sum(nil))
		if got != c.expected {
			return nil, newError(http.StatusBadRequest, "BadDigest",
				"the uploaded data doesn't match the checksum the client sent")
		}
		if c.name != "" {
			echo.Set(c.name, got)
		}
	}
	return echo, nil
}

// chunkedReader decodes an aws-chunked body: hex-size[;chunk-signature=…]
// CRLF data CRLF, repeated, ending in a zero-size chunk and optional
// "name:value" trailers. Signatures are ignored.
type chunkedReader struct {
	br        *bufio.Reader
	remaining int64
	done      bool
	trailers  map[string]string
}

func newChunkedReader(r io.Reader) *chunkedReader {
	return &chunkedReader{br: bufio.NewReaderSize(r, maxChunkLine), trailers: map[string]string{}}
}

var errMalformedChunk = newError(http.StatusBadRequest, "IncompleteBody", "malformed aws-chunked request body")

func (c *chunkedReader) readLine() ([]byte, error) {
	line, err := c.br.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return bytes.TrimRight(line, "\r\n"), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) || errors.Is(err, io.EOF) {
			return nil, errMalformedChunk
		}
		return nil, err
	}
	return bytes.TrimRight(line, "\r\n"), nil
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.done {
		return 0, io.EOF
	}
	if c.remaining == 0 {
		line, err := c.readLine()
		if err != nil {
			return 0, err
		}
		sizeField, _, _ := bytes.Cut(line, []byte(";"))
		size, err := strconv.ParseInt(string(bytes.TrimSpace(sizeField)), 16, 64)
		if err != nil || size < 0 {
			return 0, errMalformedChunk
		}
		if size == 0 {
			if err := c.readTrailers(); err != nil {
				return 0, err
			}
			c.done = true
			return 0, io.EOF
		}
		c.remaining = size
	}

	if int64(len(p)) > c.remaining {
		p = p[:c.remaining]
	}
	n, err := c.br.Read(p)
	c.remaining -= int64(n)
	if errors.Is(err, io.EOF) {
		return n, errMalformedChunk
	}
	if err != nil {
		return n, err
	}
	if c.remaining == 0 {
		line, err := c.readLine()
		if err != nil {
			return n, err
		}
		if len(line) != 0 {
			return n, errMalformedChunk
		}
	}
	return n, nil
}

func (c *chunkedReader) readTrailers() error {
	for {
		line, err := c.br.ReadSlice('\n')
		line = bytes.TrimRight(line, "\r\n")
		if len(line) > 0 {
			name, value, ok := bytes.Cut(line, []byte(":"))
			if !ok {
				return errMalformedChunk
			}
			c.trailers[strings.ToLower(string(bytes.TrimSpace(name)))] = string(bytes.TrimSpace(value))
		}
		if errors.Is(err, io.EOF) || (err == nil && len(line) == 0) {
			return nil
		}
		if err != nil {
			if errors.Is(err, bufio.ErrBufferFull) {
				return errMalformedChunk
			}
			return err
		}
	}
}
