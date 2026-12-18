package s3

import (
	"crypto/md5" //nolint:gosec // S3 ETags are MD5s
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"path"
	"strings"
	"unicode/utf8"

	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

const maxKeyLength = 1024

// bucket is one of an actor's buckets, rooted at a collection or, for a
// single-file input, at a data object.
type bucket struct {
	name string
	root string
	file bool
}

// checkKey enforces the path guard: a key must stay inside its bucket, so
// it can't have empty, "." or ".." segments. A trailing "/" is allowed and
// names a folder.
func checkKey(key string) error {
	if key == "" {
		return errInvalidArgument("an object key is required")
	}
	if len(key) > maxKeyLength {
		return newError(http.StatusBadRequest, "KeyTooLongError", fmt.Sprintf("keys are limited to %d bytes", maxKeyLength))
	}
	if !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
		return errInvalidArgument("keys must be valid UTF-8 without NUL characters")
	}
	for seg := range strings.SplitSeq(strings.TrimSuffix(key, "/"), "/") {
		if seg == "" || seg == "." || seg == ".." {
			return errInvalidArgument(fmt.Sprintf("key %q has an empty, . or .. path segment, which this proxy doesn't support", key))
		}
	}
	return nil
}

// objectPath maps a key to its iRODS path.
func (b *bucket) objectPath(key string) (string, error) {
	if err := checkKey(key); err != nil {
		return "", err
	}
	if b.file {
		if key != path.Base(b.root) {
			return "", errNoSuchKey()
		}
		return b.root, nil
	}
	return b.root + "/" + strings.TrimSuffix(key, "/"), nil
}

// keyFor maps an iRODS path under the bucket back to its key.
func (b *bucket) keyFor(p string) string {
	if b.file {
		return path.Base(b.root)
	}
	return strings.TrimPrefix(p, b.root+"/")
}

// etag is the object's MD5, as in S3, taken from the checksum iRODS keeps.
// An object without one yet gets a stand-in derived from its path, size and
// modification time. The "-1" suffix marks it as a multipart-style ETag, so
// clients that check single-part ETags against their own MD5 (rclone, the
// AWS Java SDK) skip the check instead of reporting corruption.
func etag(e *store.Entry) string {
	if e.MD5 != "" {
		return quoteETag(e.MD5)
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%d\x00%d", e.Path, e.Size, e.ModTime.UnixNano()))
	return quoteETag(hex.EncodeToString(sum[:16]) + "-1")
}

func quoteETag(s string) string { return `"` + s + `"` }

func trimETag(s string) string { return strings.Trim(s, `"`) }

// multipartETag is S3's ETag for a multipart upload: the MD5 of the parts'
// binary MD5s, then "-" and the part count.
func multipartETag(partMD5s []string) (string, error) {
	h := md5.New() //nolint:gosec // S3's ETag format, not a security control
	for _, p := range partMD5s {
		sum, err := hex.DecodeString(p)
		if err != nil || len(sum) != md5.Size {
			return "", fmt.Errorf("%q is not an MD5", p)
		}
		h.Write(sum)
	}
	return quoteETag(fmt.Sprintf("%x-%d", h.Sum(nil), len(partMD5s))), nil
}

// encodeKey applies S3's encoding-type=url: everything but unreserved
// characters and "/" is percent-encoded, with space as "+".
func encodeKey(s string) string {
	var sb strings.Builder
	for _, c := range []byte(s) {
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9',
			c == '-', c == '_', c == '.', c == '~', c == '/':
			sb.WriteByte(c)
		case c == ' ':
			sb.WriteByte('+')
		default:
			fmt.Fprintf(&sb, "%%%02X", c)
		}
	}
	return sb.String()
}
