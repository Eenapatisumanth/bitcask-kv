// Package store implements a Bitcask-style log-structured key-value store.
//
// Writes are appended to an active data file. An in-memory hash index (the
// "keydir") maps every live key to the file and offset of its latest record, so
// a read is one hash lookup plus one disk seek. Deletes append a tombstone.
// Old files are reclaimed by compaction, which rewrites only live records.
//
// On-disk record layout (little endian):
//
//	| crc32 (4) | timestamp (8) | keyLen (4) | valLen (4) | key | value |
//
// valLen == tombstoneLen marks a deletion.
package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	headerSize   = 20
	tombstoneLen = ^uint32(0)
	fileSuffix   = ".data"
)

var (
	ErrNotFound  = errors.New("key not found")
	ErrCorrupt   = errors.New("record checksum mismatch")
	ErrEmptyKey  = errors.New("key must not be empty")
	ErrClosed    = errors.New("store is closed")
	ErrTooLarge  = errors.New("key or value too large")
	maxKeySize   = 1 << 16
	maxValueSize = 1 << 26
)

type entry struct {
	fileID    int
	offset    int64
	size      int64
	timestamp int64
}

// Options configures a Store.
type Options struct {
	MaxFileSize int64 // rotate the active file once it exceeds this size
	SyncWrites  bool  // fsync after every write (durable but slower)
}

// DefaultOptions are sensible defaults for most uses.
var DefaultOptions = Options{MaxFileSize: 64 << 20, SyncWrites: false}

// Store is safe for concurrent use by multiple goroutines.
type Store struct {
	mu       sync.RWMutex
	dir      string
	opts     Options
	keydir   map[string]entry
	files    map[int]*os.File // read handles for every data file
	activeID int
	active   *os.File
	activeSz int64
	closed   bool
}

// Open opens (or creates) a store in dir and rebuilds the index from its files.
func Open(dir string, opts Options) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, opts: opts, keydir: map[string]entry{}, files: map[int]*os.File{}}
	ids, err := s.fileIDs()
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		f, err := os.Open(s.path(id))
		if err != nil {
			return nil, err
		}
		s.files[id] = f
		if err := s.loadFile(id, f); err != nil {
			return nil, fmt.Errorf("loading %s: %w", s.path(id), err)
		}
	}
	next := 1
	if len(ids) > 0 {
		next = ids[len(ids)-1] + 1
	}
	if err := s.openActive(next); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) path(id int) string {
	return filepath.Join(s.dir, fmt.Sprintf("%06d%s", id, fileSuffix))
}

func (s *Store) fileIDs() ([]int, error) {
	matches, err := filepath.Glob(filepath.Join(s.dir, "*"+fileSuffix))
	if err != nil {
		return nil, err
	}
	var ids []int
	for _, m := range matches {
		id, err := strconv.Atoi(strings.TrimSuffix(filepath.Base(m), fileSuffix))
		if err == nil {
			ids = append(ids, id)
		}
	}
	sort.Ints(ids)
	return ids, nil
}

func (s *Store) openActive(id int) error {
	f, err := os.OpenFile(s.path(id), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	s.active, s.activeID, s.activeSz = f, id, info.Size()
	s.files[id] = f
	return nil
}

// loadFile replays a data file into the keydir. A torn record at the end of a
// file (from a crash mid-write) is truncated rather than treated as fatal.
func (s *Store) loadFile(id int, f *os.File) error {
	var offset int64
	for {
		key, _, ts, size, deleted, err := readRecord(f, offset)
		if err == io.EOF {
			return nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrCorrupt) {
			return os.Truncate(s.path(id), offset)
		}
		if err != nil {
			return err
		}
		if deleted {
			delete(s.keydir, key)
		} else {
			s.keydir[key] = entry{fileID: id, offset: offset, size: size, timestamp: ts}
		}
		offset += size
	}
}

func encodeRecord(key, value []byte, deleted bool) []byte {
	buf := make([]byte, headerSize+len(key)+len(value))
	binary.LittleEndian.PutUint64(buf[4:12], uint64(time.Now().UnixNano()))
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(key)))
	valLen := uint32(len(value))
	if deleted {
		valLen = tombstoneLen
	}
	binary.LittleEndian.PutUint32(buf[16:20], valLen)
	copy(buf[headerSize:], key)
	copy(buf[headerSize+len(key):], value)
	binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))
	return buf
}

func readRecord(r io.ReaderAt, offset int64) (key string, value []byte, ts, size int64, deleted bool, err error) {
	header := make([]byte, headerSize)
	n, err := r.ReadAt(header, offset)
	if err == io.EOF && n == 0 {
		return "", nil, 0, 0, false, io.EOF
	}
	if n < headerSize {
		return "", nil, 0, 0, false, io.ErrUnexpectedEOF
	}
	crc := binary.LittleEndian.Uint32(header[0:4])
	ts = int64(binary.LittleEndian.Uint64(header[4:12]))
	keyLen := binary.LittleEndian.Uint32(header[12:16])
	valLen := binary.LittleEndian.Uint32(header[16:20])
	deleted = valLen == tombstoneLen
	if deleted {
		valLen = 0
	}
	if keyLen > uint32(maxKeySize) || valLen > uint32(maxValueSize) {
		return "", nil, 0, 0, false, ErrCorrupt
	}
	body := make([]byte, int(keyLen)+int(valLen))
	if n, err := r.ReadAt(body, offset+headerSize); n < len(body) {
		if err == nil || err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return "", nil, 0, 0, false, err
	}
	h := crc32.NewIEEE()
	h.Write(header[4:])
	h.Write(body)
	if h.Sum32() != crc {
		return "", nil, 0, 0, false, ErrCorrupt
	}
	return string(body[:keyLen]), body[keyLen:], ts, int64(headerSize) + int64(len(body)), deleted, nil
}

func (s *Store) appendRecord(key, value []byte, deleted bool) (entry, error) {
	if s.activeSz >= s.opts.MaxFileSize && s.opts.MaxFileSize > 0 {
		if err := s.openActive(s.activeID + 1); err != nil {
			return entry{}, err
		}
	}
	rec := encodeRecord(key, value, deleted)
	if _, err := s.active.Write(rec); err != nil {
		return entry{}, err
	}
	if s.opts.SyncWrites {
		if err := s.active.Sync(); err != nil {
			return entry{}, err
		}
	}
	e := entry{fileID: s.activeID, offset: s.activeSz, size: int64(len(rec)), timestamp: time.Now().UnixNano()}
	s.activeSz += int64(len(rec))
	return e, nil
}

// Put stores value under key, overwriting any previous value.
func (s *Store) Put(key string, value []byte) error {
	if key == "" {
		return ErrEmptyKey
	}
	if len(key) > maxKeySize || len(value) > maxValueSize {
		return ErrTooLarge
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	e, err := s.appendRecord([]byte(key), value, false)
	if err != nil {
		return err
	}
	s.keydir[key] = e
	return nil
}

// Get returns the latest value for key.
func (s *Store) Get(key string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	e, ok := s.keydir[key]
	if !ok {
		return nil, ErrNotFound
	}
	_, value, _, _, _, err := readRecord(s.files[e.fileID], e.offset)
	return value, err
}

// Delete removes key. Deleting a missing key is not an error.
func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if _, ok := s.keydir[key]; !ok {
		return nil
	}
	if _, err := s.appendRecord([]byte(key), nil, true); err != nil {
		return err
	}
	delete(s.keydir, key)
	return nil
}

// Keys returns all live keys in sorted order.
func (s *Store) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	keys := make([]string, 0, len(s.keydir))
	for k := range s.keydir {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Len returns the number of live keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.keydir)
}

// Stats reports disk usage, useful for deciding when to compact.
type Stats struct {
	Keys      int
	DataFiles int
	DiskBytes int64
	LiveBytes int64
}

func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Stats{Keys: len(s.keydir), DataFiles: len(s.files)}
	for _, f := range s.files {
		if info, err := f.Stat(); err == nil {
			st.DiskBytes += info.Size()
		}
	}
	for _, e := range s.keydir {
		st.LiveBytes += e.size
	}
	return st
}

// Compact rewrites all live records into a fresh file and deletes the old
// files, reclaiming space used by overwritten and deleted keys.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	oldIDs := make([]int, 0, len(s.files))
	for id := range s.files {
		oldIDs = append(oldIDs, id)
	}

	newID := s.activeID + 1
	tmpPath := s.path(newID) + ".tmp"
	out, err := os.Create(tmpPath)
	if err != nil {
		return err
	}
	newKeydir := make(map[string]entry, len(s.keydir))
	var offset int64
	for key, e := range s.keydir {
		_, value, _, _, _, err := readRecord(s.files[e.fileID], e.offset)
		if err != nil {
			out.Close()
			os.Remove(tmpPath)
			return err
		}
		rec := encodeRecord([]byte(key), value, false)
		if _, err := out.Write(rec); err != nil {
			out.Close()
			os.Remove(tmpPath)
			return err
		}
		newKeydir[key] = entry{fileID: newID, offset: offset, size: int64(len(rec)), timestamp: e.timestamp}
		offset += int64(len(rec))
	}
	if err := out.Sync(); err != nil {
		return err
	}
	out.Close()
	// rename is atomic: a crash leaves either the old files or the complete new one
	if err := os.Rename(tmpPath, s.path(newID)); err != nil {
		return err
	}

	for _, id := range oldIDs {
		s.files[id].Close()
		os.Remove(s.path(id))
		delete(s.files, id)
	}
	f, err := os.Open(s.path(newID))
	if err != nil {
		return err
	}
	s.files[newID] = f
	s.keydir = newKeydir
	return s.openActive(newID + 1)
}

// Sync flushes the active file to disk.
func (s *Store) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active.Sync()
}

// Close syncs and closes all files.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	err := s.active.Sync()
	for _, f := range s.files {
		if cerr := f.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}
