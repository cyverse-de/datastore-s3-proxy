// Package bucketmap maps each actor's bucket names to Data Store paths.
package bucketmap

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path"
	"regexp"
	"slices"
	"sync"
	"time"
)

// Map is the file format: actor name → bucket name → absolute iRODS path.
type Map map[string]map[string]string

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

// ValidBucketName reports whether name follows the subset of S3 bucket
// naming rules the proxy allows: 3–63 lowercase letters, digits and hyphens.
func ValidBucketName(name string) bool { return bucketName.MatchString(name) }

// Validate checks bucket names and paths.
func (m Map) Validate() error {
	for actor, buckets := range m {
		for name, p := range buckets {
			if !ValidBucketName(name) {
				return fmt.Errorf("actor %s: invalid bucket name %q", actor, name)
			}
			if !path.IsAbs(p) || path.Clean(p) != p || p == "/" {
				return fmt.Errorf("actor %s: bucket %s: path %q must be absolute, clean and not /", actor, name, p)
			}
		}
	}
	return nil
}

// Source looks up an actor's buckets.
type Source interface {
	Buckets(actor string) (map[string]string, error)
}

// File reads a Map from a JSON file and reloads it when the file changes, as
// it does when a mounted ConfigMap is updated.
type File struct {
	path string

	mu      sync.Mutex
	modTime time.Time
	size    int64
	current Map
}

// NewFile loads the map at p.
func NewFile(p string) (*File, error) {
	f := &File{path: p}
	if err := f.reload(); err != nil {
		return nil, err
	}
	return f, nil
}

func (f *File) reload() error {
	info, err := os.Stat(f.path)
	if err != nil {
		return fmt.Errorf("reading bucket map: %w", err)
	}
	if f.current != nil && info.ModTime().Equal(f.modTime) && info.Size() == f.size {
		return nil
	}

	data, err := os.ReadFile(f.path)
	if err != nil {
		return fmt.Errorf("reading bucket map: %w", err)
	}
	var m Map
	if err := json.Unmarshal(data, &m); err != nil {
		return fmt.Errorf("parsing bucket map %s: %w", f.path, err)
	}
	if err := m.Validate(); err != nil {
		return fmt.Errorf("bucket map %s: %w", f.path, err)
	}
	if m == nil {
		m = Map{}
	}
	f.current, f.modTime, f.size = m, info.ModTime(), info.Size()
	return nil
}

// Buckets returns the actor's buckets, or an empty map for an unknown actor.
// A map that fails to reload is reported, and the last good one is not used,
// so a broken update can't leave stale grants in place.
func (f *File) Buckets(actor string) (map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.reload(); err != nil {
		return nil, err
	}
	buckets := f.current[actor]
	if buckets == nil {
		return map[string]string{}, nil
	}
	return buckets, nil
}

// Names returns bucket names in sorted order.
func Names(buckets map[string]string) []string {
	return slices.Sorted(maps.Keys(buckets))
}
