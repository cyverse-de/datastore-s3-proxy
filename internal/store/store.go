// Package store abstracts the Data Store operations the S3 front end needs.
package store

import (
	"context"
	"fmt"
	"io"
	"time"
)

// Entry describes a data object or collection.
type Entry struct {
	Path    string
	Name    string
	IsDir   bool
	Size    int64
	ModTime time.Time
	// MD5 is the hex MD5 iRODS recorded for the data object, or "" when it
	// has none yet. The Data Store computes it asynchronously, within about half a minute of a write.
	MD5 string
}

// ReadSeekCloser is an open data object positioned for reading.
type ReadSeekCloser interface {
	io.ReadSeeker
	io.Closer
}

// ObjectWriter writes a new data object.
type ObjectWriter interface {
	io.Writer
	// Commit finishes the write.
	Commit() error
	// Abort discards the write and removes the partial object.
	Abort() error
}

// ParallelWriter is a new data object held open so that ranges of it can
// be written concurrently and in any order. It holds one iRODS connection
// until Close or Abort.
type ParallelWriter interface {
	// WriteAt copies r to EOF into the object starting at off.
	WriteAt(ctx context.Context, r io.Reader, off int64) (int64, error)
	// Close finishes the object once in-flight writes complete.
	Close() error
	// Abort closes and removes the object.
	Abort() error
}

// Store is the set of Data Store operations used by the S3 handlers. All
// paths are absolute iRODS paths.
type Store interface {
	Stat(ctx context.Context, path string) (*Entry, error)
	// Open opens a data object for reading.
	Open(ctx context.Context, path string) (ReadSeekCloser, error)
	// Create creates or truncates a data object, making missing parent
	// collections first. The caller must Commit or Abort the writer.
	Create(ctx context.Context, path string) (ObjectWriter, error)
	// CreateParallel creates or truncates a data object for writing at
	// offsets, making missing parent collections first.
	CreateParallel(ctx context.Context, path string) (ParallelWriter, error)
	// ListDir lists the direct children of a collection.
	ListDir(ctx context.Context, path string) ([]Entry, error)
	// ListTree lists every data object under a collection, at any depth.
	ListTree(ctx context.Context, path string) ([]Entry, error)
	MakeDir(ctx context.Context, path string) error
	// RemoveFile deletes a data object. trash=false skips the iRODS trash.
	// Removing a missing object succeeds.
	RemoveFile(ctx context.Context, path string, trash bool) error
	// RemoveDir deletes a collection. Removing a missing collection succeeds.
	RemoveDir(ctx context.Context, path string, recursive bool) error
	// Copy copies a data object server-side, replacing dst if it exists.
	Copy(ctx context.Context, src, dst string) error
	// Rename moves a data object, replacing dst if it exists.
	Rename(ctx context.Context, src, dst string) error
}

// NotFoundError means the path doesn't exist or isn't visible to the user.
type NotFoundError struct{ Path string }

func (e *NotFoundError) Error() string { return fmt.Sprintf("%s: not found", e.Path) }

// AccessDeniedError means iRODS refused the operation for the user.
type AccessDeniedError struct{ Path string }

func (e *AccessDeniedError) Error() string { return fmt.Sprintf("%s: access denied", e.Path) }

// BusyError means every iRODS connection was in use for longer than the
// configured wait.
type BusyError struct{}

func (e *BusyError) Error() string { return "all iRODS connections are busy" }

// LockedError means iRODS refused to open a data object for writing,
// usually because another write or a replication still holds it.
type LockedError struct{ Path string }

func (e *LockedError) Error() string { return fmt.Sprintf("%s: locked by another operation", e.Path) }

// NotEmptyError means a collection couldn't be removed because it still
// has children.
type NotEmptyError struct{ Path string }

func (e *NotEmptyError) Error() string { return fmt.Sprintf("%s: collection is not empty", e.Path) }

// WrongTypeError means a collection was found where a data object was
// expected, or the reverse.
type WrongTypeError struct {
	Path    string
	WantDir bool
}

func (e *WrongTypeError) Error() string {
	if e.WantDir {
		return fmt.Sprintf("%s: not a collection", e.Path)
	}
	return fmt.Sprintf("%s: is a collection", e.Path)
}

var (
	_ Store = (*IRODS)(nil)
	_ Store = (*Memory)(nil)
)
