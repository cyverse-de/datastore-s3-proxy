package s3

import (
	"cmp"
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

const defaultMaxKeys = 1000

// listItem is an object or a common prefix in a listing.
type listItem struct {
	key      string
	isPrefix bool
	entry    store.Entry
}

type listParams struct {
	v2        bool
	prefix    string
	delimiter string
	after     string
	maxKeys   int
	encode    bool
}

func parseListParams(r *http.Request) (*listParams, error) {
	q := r.URL.Query()
	p := &listParams{
		v2:        q.Get("list-type") == "2",
		prefix:    q.Get("prefix"),
		delimiter: q.Get("delimiter"),
		maxKeys:   defaultMaxKeys,
	}

	switch q.Get("encoding-type") {
	case "":
	case "url":
		p.encode = true
	default:
		return nil, errInvalidArgument("encoding-type must be url")
	}

	if v := q.Get("max-keys"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return nil, errInvalidArgument("max-keys must be a non-negative integer")
		}
		p.maxKeys = min(n, defaultMaxKeys)
	}

	switch {
	case !p.v2:
		p.after = q.Get("marker")
	case q.Get("continuation-token") != "":
		after, err := base64.RawURLEncoding.DecodeString(q.Get("continuation-token"))
		if err != nil {
			return nil, errInvalidArgument("the continuation token is invalid")
		}
		p.after = string(after)
	default:
		p.after = q.Get("start-after")
	}
	return p, nil
}

func (s *Server) listObjects(w http.ResponseWriter, r *http.Request, b *bucket) error {
	params, err := parseListParams(r)
	if err != nil {
		return err
	}
	infoFrom(r.Context()).irods = b.root

	items, err := s.listItems(r, b, params.prefix, params.delimiter)
	if err != nil {
		return err
	}
	start, _ := slices.BinarySearchFunc(items, params.after, func(it listItem, after string) int {
		if it.key <= after {
			return -1
		}
		return 1
	})
	items = items[start:]
	truncated := len(items) > params.maxKeys
	items = items[:min(len(items), params.maxKeys)]

	enc := func(s string) string {
		if params.encode {
			return encodeKey(s)
		}
		return s
	}
	result := listBucketResult{
		Xmlns:     s3Namespace,
		Name:      b.name,
		Prefix:    enc(params.prefix),
		Delimiter: enc(params.delimiter),
		MaxKeys:   params.maxKeys,
	}
	if params.encode {
		result.EncodingType = "url"
	}
	for _, it := range items {
		if it.isPrefix {
			result.CommonPrefixes = append(result.CommonPrefixes, commonPrefix{Prefix: enc(it.key)})
			continue
		}
		result.Contents = append(result.Contents, objectInfo{
			Key:          enc(it.key),
			LastModified: s3Time(it.entry.ModTime),
			ETag:         etag(&it.entry),
			Size:         it.entry.Size,
			StorageClass: "STANDARD",
		})
	}

	result.IsTruncated = truncated
	q := r.URL.Query()
	if params.v2 {
		count := len(items)
		result.KeyCount = &count
		result.ContinuationToken = q.Get("continuation-token")
		result.StartAfter = enc(q.Get("start-after"))
		if truncated {
			result.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(items[len(items)-1].key))
		}
	} else {
		marker := enc(params.after)
		result.Marker = &marker
		if truncated {
			result.NextMarker = enc(items[len(items)-1].key)
		}
	}
	writeXML(w, http.StatusOK, result)
	return nil
}

// listItems returns every object and common prefix matching prefix and
// delimiter, sorted by key.
func (s *Server) listItems(r *http.Request, b *bucket, prefix, delimiter string) ([]listItem, error) {
	if b.file {
		e, err := s.cfg.Store.Stat(r.Context(), b.root)
		if err != nil {
			return nil, err
		}
		key := b.keyFor(b.root)
		if !strings.HasPrefix(key, prefix) {
			return nil, nil
		}
		return []listItem{{key: key, entry: *e}}, nil
	}

	// Only the collection named by the prefix's directory part can hold
	// matching keys.
	dirKey := prefix[:strings.LastIndex(prefix, "/")+1]
	dir := b.root
	if dirKey != "" {
		if checkKey(dirKey) != nil {
			return nil, nil
		}
		dir = b.root + "/" + strings.TrimSuffix(dirKey, "/")
	}

	var entries []store.Entry
	var err error
	if delimiter == "/" {
		entries, err = s.cfg.Store.ListDir(r.Context(), dir)
	} else {
		entries, err = s.cfg.Store.ListTree(r.Context(), dir)
	}
	if _, ok := errors.AsType[*store.NotFoundError](err); ok {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var items []listItem
	seenPrefix := map[string]bool{}
	addPrefix := func(p string) {
		if !seenPrefix[p] {
			seenPrefix[p] = true
			items = append(items, listItem{key: p, isPrefix: true})
		}
	}
	for _, e := range entries {
		if s.hidden(e.Path) {
			continue
		}
		key := b.keyFor(e.Path)
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if e.IsDir {
			// Only ListDir returns collections, and only for delimiter "/".
			addPrefix(key + "/")
			continue
		}
		if delimiter != "" {
			if i := strings.Index(key[len(prefix):], delimiter); i >= 0 {
				addPrefix(key[:len(prefix)+i+len(delimiter)])
				continue
			}
		}
		items = append(items, listItem{key: key, entry: e})
	}
	slices.SortFunc(items, func(a, b listItem) int { return cmp.Compare(a.key, b.key) })
	return items, nil
}
