package store

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path"
	"strconv"
	"strings"
	"time"

	irodsfs "github.com/cyverse/go-irodsclient/fs"
	"github.com/cyverse/go-irodsclient/irods/common"
	"github.com/cyverse/go-irodsclient/irods/message"
	"github.com/cyverse/go-irodsclient/irods/types"
	"github.com/cyverse/go-irodsclient/irods/util"
)

// IRODSConfig holds the settings for connecting to iRODS as a proxy user that
// acts on behalf of one DE user.
type IRODSConfig struct {
	Host            string
	Port            int
	Zone            string
	ProxyUser       string
	ProxyPassword   string
	ClientUser      string
	DefaultResource string
	// MaxConnections caps concurrent iRODS operations, streams included.
	MaxConnections int
	// ConnectionWait is how long a request waits for a free connection
	// before it fails with BusyError.
	ConnectionWait time.Duration
}

// IRODS is a Store backed by go-irodsclient.
type IRODS struct {
	fs    *irodsfs.FileSystem
	slots chan struct{}
	wait  time.Duration
	// threads is the thread count parallel opens report to iRODS.
	threads int
}

// NewIRODS connects to iRODS. Call Close when done.
func NewIRODS(cfg IRODSConfig) (*IRODS, error) {
	if cfg.MaxConnections < 1 {
		return nil, fmt.Errorf("MaxConnections must be at least 1, got %d", cfg.MaxConnections)
	}

	account, err := types.CreateIRODSProxyAccount(cfg.Host, cfg.Port, cfg.ClientUser, cfg.Zone,
		cfg.ProxyUser, cfg.Zone, types.AuthSchemeNative, cfg.ProxyPassword, cfg.DefaultResource)
	if err != nil {
		return nil, fmt.Errorf("creating iRODS proxy account: %w", err)
	}

	fsConfig := irodsfs.NewFileSystemConfig("datastore-s3-proxy")
	fsConfig.IOConnection.MaxNumber = cfg.MaxConnections
	fsConfig.IOConnection.MaxIdleNumber = cfg.MaxConnections
	// Agents expect to see changes made outside the proxy, and ACL changes
	// must apply immediately, so nothing is cached.
	fsConfig.Cache.Backend = &irodsfs.CacheBackendConfig{Type: irodsfs.CacheBackendTypeNone}

	fs, err := irodsfs.NewFileSystem(account, fsConfig)
	if err != nil {
		return nil, fmt.Errorf("connecting to iRODS at %s:%d as %s for %s: %w",
			cfg.Host, cfg.Port, cfg.ProxyUser, cfg.ClientUser, err)
	}

	return &IRODS{
		fs:      fs,
		slots:   make(chan struct{}, cfg.MaxConnections),
		wait:    cfg.ConnectionWait,
		threads: cfg.MaxConnections,
	}, nil
}

// Close releases every iRODS connection.
func (s *IRODS) Close() { s.fs.Release() }

func (s *IRODS) acquire(ctx context.Context) error {
	select {
	case s.slots <- struct{}{}:
		return nil
	default:
	}

	timer := time.NewTimer(s.wait)
	defer timer.Stop()
	select {
	case s.slots <- struct{}{}:
		return nil
	case <-timer.C:
		return &BusyError{}
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *IRODS) release() { <-s.slots }

// withSlot runs fn while holding one connection slot.
func (s *IRODS) withSlot(ctx context.Context, fn func() error) error {
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.release()
	return fn()
}

// mapError turns iRODS errors into the package's typed errors.
func mapError(p string, err error) error {
	if err == nil {
		return nil
	}
	if types.IsFileNotFoundError(err) {
		return &NotFoundError{Path: p}
	}
	switch types.GetIRODSErrorCode(err) {
	case common.CAT_NO_ACCESS_PERMISSION, common.SYS_NO_API_PRIV:
		return &AccessDeniedError{Path: p}
	case common.CAT_UNKNOWN_COLLECTION, common.CAT_UNKNOWN_FILE, common.USER_FILE_DOES_NOT_EXIST:
		return &NotFoundError{Path: p}
	case common.HIERARCHY_ERROR:
		return &LockedError{Path: p}
	case common.CAT_COLLECTION_NOT_EMPTY:
		return &NotEmptyError{Path: p}
	}
	return err
}

// ignoreNotFound makes removing something that is already gone succeed.
func ignoreNotFound(err error) error {
	if _, ok := errors.AsType[*NotFoundError](err); ok {
		return nil
	}
	return err
}

func toEntry(e *irodsfs.Entry) *Entry {
	return &Entry{
		Path:    e.Path,
		Name:    e.Name,
		IsDir:   e.Type == irodsfs.DirectoryEntry,
		Size:    e.Size,
		ModTime: e.ModifyTime,
		MD5:     md5Hex(e.CheckSumAlgorithm, e.CheckSum),
	}
}

// md5Hex returns an MD5 checksum as hex, or "" for any other algorithm.
func md5Hex(algorithm types.ChecksumAlgorithm, sum []byte) string {
	if algorithm != types.ChecksumAlgorithmMD5 || len(sum) == 0 {
		return ""
	}
	return hex.EncodeToString(sum)
}

func (s *IRODS) Stat(ctx context.Context, p string) (*Entry, error) {
	var entry *Entry
	err := s.withSlot(ctx, func() error {
		e, err := s.fs.Stat(p)
		if err != nil {
			return mapError(p, err)
		}
		entry = toEntry(e)
		return nil
	})
	return entry, err
}

// ioBufferSize is how much data each iRODS read or write request moves.
// Every request costs a round trip, so small ones throttle throughput badly
// on high-latency links: io.Copy's 32 KiB gives about 200 KiB/s at 150 ms.
const ioBufferSize = 8 << 20

// readHandle buffers reads from a data object and releases its connection
// slot when closed.
type readHandle struct {
	h       *irodsfs.FileHandle
	br      *bufio.Reader
	pos     int64
	release func()
}

func (r *readHandle) Read(p []byte) (int, error) {
	n, err := r.br.Read(p)
	r.pos += int64(n)
	return n, err
}

func (r *readHandle) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekCurrent && offset == 0 {
		return r.pos, nil
	}
	if whence == io.SeekCurrent {
		offset, whence = r.pos+offset, io.SeekStart
	}
	pos, err := r.h.Seek(offset, whence)
	if err != nil {
		return 0, err
	}
	r.pos = pos
	r.br.Reset(r.h)
	return pos, nil
}

func (r *readHandle) Close() error {
	defer r.release()
	return r.h.Close()
}

// writeHandle buffers writes to a data object. It keeps its connection
// slot until Commit or Abort, so the final stat can't be refused for lack of
// a slot after the data has been written.
type writeHandle struct {
	s       *IRODS
	path    string
	h       *irodsfs.FileHandle
	bw      *bufio.Writer
	release func()
}

func (w *writeHandle) Write(p []byte) (int, error) { return w.bw.Write(p) }

func (w *writeHandle) Commit() error {
	defer w.release()
	return mapError(w.path, errors.Join(w.bw.Flush(), w.h.Close()))
}

func (w *writeHandle) Abort() error {
	defer w.release()
	closeErr := w.h.Close()
	removeErr := ignoreNotFound(mapError(w.path, w.s.fs.RemoveFile(w.path, true)))
	return errors.Join(closeErr, removeErr)
}

func (s *IRODS) Open(ctx context.Context, p string) (ReadSeekCloser, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	h, err := s.fs.OpenFile(p, "", string(types.FileOpenModeReadOnly))
	if err != nil {
		s.release()
		return nil, mapError(p, err)
	}
	return &readHandle{h: h, br: bufio.NewReaderSize(h, ioBufferSize), release: s.release}, nil
}

func (s *IRODS) Create(ctx context.Context, p string) (ObjectWriter, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	if err := s.fs.MakeDir(path.Dir(p), true); err != nil {
		s.release()
		return nil, mapError(path.Dir(p), err)
	}
	h, err := s.fs.CreateFile(p, "", string(types.FileOpenModeWriteOnly))
	if err != nil {
		s.release()
		return nil, mapError(p, err)
	}
	return &writeHandle{s: s, path: p, h: h, bw: bufio.NewWriterSize(h, ioBufferSize), release: s.release}, nil
}

func (s *IRODS) ListDir(ctx context.Context, p string) ([]Entry, error) {
	var entries []Entry
	err := s.withSlot(ctx, func() error {
		list, err := s.fs.List(p)
		if err != nil {
			return mapError(p, err)
		}
		entries = make([]Entry, 0, len(list))
		for _, e := range list {
			entries = append(entries, *toEntry(e))
		}
		return nil
	})
	return entries, err
}

func (s *IRODS) ListTree(ctx context.Context, root string) ([]Entry, error) {
	// GenQuery has no way to escape a quote inside a condition value.
	if strings.Contains(root, "'") {
		return s.walkTree(ctx, root)
	}

	var entries []Entry
	err := s.withSlot(ctx, func() error {
		var err error
		entries, err = s.queryTree(root)
		return mapError(root, err)
	})
	return entries, err
}

// queryTree lists every good replica under root with paged GenQuery, rather
// than walking the collection tree one collection at a time.
func (s *IRODS) queryTree(root string) ([]Entry, error) {
	conn, err := s.fs.GetMetadataConnection(false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = s.fs.ReturnMetadataConnection(conn) }() //nolint:errcheck // returning to the pool can't usefully fail here

	conn.Lock()
	defer conn.Unlock()

	// LIKE treats _ and % in root as wildcards, so matches are re-checked
	// against the real prefix below.
	collCondition := fmt.Sprintf("= '%s' || like '%s/%%'", root, root)
	prefix := root + "/"
	seen := map[string]int{}
	var entries []Entry

	continueIndex := 0
	for {
		query := message.NewIRODSMessageQueryRequest(common.MaxQueryRows, continueIndex, 0, 0)
		query.AddKeyVal(common.ZONE_KW, conn.GetAccount().ClientZone)
		query.AddSelect(common.ICAT_COLUMN_COLL_NAME)
		query.AddSelect(common.ICAT_COLUMN_DATA_NAME)
		query.AddSelect(common.ICAT_COLUMN_DATA_SIZE)
		query.AddSelect(common.ICAT_COLUMN_D_MODIFY_TIME)
		query.AddSelect(common.ICAT_COLUMN_D_DATA_CHECKSUM)
		query.AddCondition(common.ICAT_COLUMN_COLL_NAME, collCondition)
		query.AddEqualStringCondition(common.ICAT_COLUMN_D_REPL_STATUS, "1")

		result := message.IRODSMessageQueryResponse{}
		err := conn.Request(query, &result, nil, conn.GetLongResponseOperationTimeout())
		if err == nil {
			err = result.CheckError()
		}
		if err != nil {
			if types.GetIRODSErrorCode(err) == common.CAT_NO_ROWS_FOUND {
				break
			}
			return nil, fmt.Errorf("querying data objects under %s: %w", root, err)
		}

		rows, err := parseTreeRows(&result)
		if err != nil {
			return nil, fmt.Errorf("parsing data object query results under %s: %w", root, err)
		}
		// Each good replica is a row; keep one per object, preferring a
		// replica that already has its checksum.
		for _, e := range rows {
			if !strings.HasPrefix(e.Path, prefix) {
				continue
			}
			if i, ok := seen[e.Path]; ok {
				if entries[i].MD5 == "" {
					entries[i].MD5 = e.MD5
				}
				continue
			}
			seen[e.Path] = len(entries)
			entries = append(entries, e)
		}

		continueIndex = result.ContinueIndex
		if continueIndex == 0 {
			break
		}
	}
	return entries, nil
}

func parseTreeRows(result *message.IRODSMessageQueryResponse) ([]Entry, error) {
	if result.RowCount == 0 {
		return nil, nil
	}
	if result.AttributeCount > len(result.SQLResult) {
		return nil, fmt.Errorf("expected %d columns, got %d", result.AttributeCount, len(result.SQLResult))
	}
	colls := make([]string, result.RowCount)
	entries := make([]Entry, result.RowCount)
	// SQLResult is padded past AttributeCount with empty columns.
	for _, col := range result.SQLResult[:result.AttributeCount] {
		if len(col.Values) != result.RowCount {
			return nil, fmt.Errorf("column %d has %d values, want %d", col.AttributeIndex, len(col.Values), result.RowCount)
		}
		for row, value := range col.Values {
			switch col.AttributeIndex {
			case int(common.ICAT_COLUMN_COLL_NAME):
				colls[row] = value
			case int(common.ICAT_COLUMN_DATA_NAME):
				entries[row].Name = value
			case int(common.ICAT_COLUMN_DATA_SIZE):
				size, err := strconv.ParseInt(value, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("parsing size %q: %w", value, err)
				}
				entries[row].Size = size
			case int(common.ICAT_COLUMN_D_MODIFY_TIME):
				t, err := util.GetIRODSDateTime(value)
				if err != nil {
					return nil, fmt.Errorf("parsing modify time %q: %w", value, err)
				}
				entries[row].ModTime = t
			case int(common.ICAT_COLUMN_D_DATA_CHECKSUM):
				sum, err := types.CreateIRODSChecksum(value)
				if err != nil {
					return nil, fmt.Errorf("parsing checksum %q: %w", value, err)
				}
				entries[row].MD5 = md5Hex(sum.Algorithm, sum.Checksum)
			}
		}
	}
	for i := range entries {
		entries[i].Path = util.MakeIRODSPath(colls[i], entries[i].Name)
	}
	return entries, nil
}

func (s *IRODS) walkTree(ctx context.Context, root string) ([]Entry, error) {
	children, err := s.ListDir(ctx, root)
	if err != nil {
		return nil, err
	}
	var entries []Entry
	for _, c := range children {
		if !c.IsDir {
			entries = append(entries, c)
			continue
		}
		sub, err := s.walkTree(ctx, c.Path)
		if err != nil {
			return nil, err
		}
		entries = append(entries, sub...)
	}
	return entries, nil
}

func (s *IRODS) MakeDir(ctx context.Context, p string) error {
	return s.withSlot(ctx, func() error {
		return mapError(p, s.fs.MakeDir(p, true))
	})
}

func (s *IRODS) RemoveFile(ctx context.Context, p string, trash bool) error {
	return s.withSlot(ctx, func() error {
		return ignoreNotFound(mapError(p, s.fs.RemoveFile(p, !trash)))
	})
}

func (s *IRODS) RemoveDir(ctx context.Context, p string, recursive bool) error {
	return s.withSlot(ctx, func() error {
		return ignoreNotFound(mapError(p, s.fs.RemoveDir(p, recursive, true)))
	})
}

func (s *IRODS) Copy(ctx context.Context, src, dst string) error {
	return s.withSlot(ctx, func() error {
		if err := s.fs.MakeDir(path.Dir(dst), true); err != nil {
			return mapError(path.Dir(dst), err)
		}
		return mapError(src, s.fs.CopyFileToFile(src, dst, true))
	})
}

func (s *IRODS) Rename(ctx context.Context, src, dst string) error {
	return s.withSlot(ctx, func() error {
		if err := s.fs.MakeDir(path.Dir(dst), true); err != nil {
			return mapError(path.Dir(dst), err)
		}
		if s.fs.ExistsFile(dst) {
			if err := s.fs.RemoveFile(dst, true); err != nil {
				return mapError(dst, err)
			}
		}
		return mapError(src, s.fs.RenameFileToFile(src, dst))
	})
}
