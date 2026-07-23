package adapters

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"io"
	"os"
	"time"

	"github.com/bnema/nefertty/internal/ports"
	"go.etcd.io/bbolt"
	bbolterrors "go.etcd.io/bbolt/errors"
	"golang.org/x/sys/unix"
)

const maxDatabaseSize = 64 << 20

type boltSessionStore struct {
	db       *bbolt.DB
	closeErr error
	closed   bool
}

func OpenSessionStore() (ports.SessionStore, error) {
	dirFD, created, err := openStoreDirectory()
	if err != nil {
		return nil, err
	}
	options := newSessionStoreOptions(dirFD, created)
	db, openErr := bbolt.Open("session.db", 0o600, options)
	closeErr := unix.Close(dirFD)
	if openErr != nil {
		err = mapOpenError(openErr, created)
		if closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		return nil, err
	}
	if closeErr != nil {
		return nil, ports.NewError(ports.OpenFailed, errors.Join(closeErr, db.Close()))
	}
	store := &boltSessionStore{db: db}
	if created {
		if err = db.Update(initialize); err != nil {
			if errors.Is(err, bbolterrors.ErrMaxSizeReached) {
				err = ports.NewError(ports.LimitExceeded, err)
			} else {
				err = ports.NewError(ports.OpenFailed, err)
			}
			return nil, closeDatabaseAfterError(db, err)
		}
	}
	if err = store.validateStartup(); err != nil {
		return nil, closeDatabaseAfterError(db, err)
	}
	if _, err = store.Load(); err != nil {
		return nil, closeDatabaseAfterError(db, err)
	}
	return store, nil
}

func newSessionStoreOptions(dirFD int, created bool) *bbolt.Options {
	options := &bbolt.Options{Timeout: time.Second, NoSync: false, NoGrowSync: false, MaxSize: maxDatabaseSize}
	options.OpenFile = func(_ string, flags int, mode os.FileMode) (*os.File, error) {
		file, openErr := openDatabaseAt(dirFD, created, flags, mode)
		if openErr != nil {
			return nil, openErr
		}
		statErr := validatePhysicalDatabase(file, created)
		if statErr != nil {
			if closeErr := file.Close(); closeErr != nil {
				statErr = errors.Join(statErr, closeErr)
			}
			return nil, statErr
		}
		return file, nil
	}
	return options
}

func validatePhysicalDatabase(file *os.File, created bool) error {
	var stat unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &stat); err != nil {
		return err
	}
	if stat.Size > maxDatabaseSize {
		return bbolterrors.ErrMaxSizeReached
	}
	if created || stat.Size == 0 {
		return nil
	}

	// bbolt chooses the valid meta page with the highest transaction ID. Mirror
	// that choice before mmap so a stale meta page cannot hide a truncated file.
	meta0, valid0, err := readPhysicalMeta(file, 0)
	if err != nil {
		return err
	}
	secondOffset := int64(os.Getpagesize())
	if valid0 && meta0.pageSize != 0 {
		secondOffset = int64(meta0.pageSize)
	}
	meta1, valid1, err := readPhysicalMeta(file, secondOffset)
	if err != nil {
		return err
	}
	if !valid0 && !valid1 {
		return bbolterrors.ErrInvalid
	}
	selected := meta0
	if !valid0 || valid1 && meta1.txid > meta0.txid {
		selected = meta1
	}
	pageSize := uint64(selected.pageSize)
	if pageSize == 0 || selected.highWater < 4 || selected.highWater > uint64(stat.Size)/pageSize {
		return bbolterrors.ErrInvalidMapping
	}
	return nil
}

const (
	physicalPageHeaderSize = 16
	physicalMetaSize       = 64
	physicalMetaMagic      = 0xED0CDAED
	physicalMetaVersion    = 2
)

type physicalMeta struct {
	pageSize  uint32
	highWater uint64
	txid      uint64
}

func readPhysicalMeta(file *os.File, offset int64) (physicalMeta, bool, error) {
	var page [physicalPageHeaderSize + physicalMetaSize]byte
	n, err := file.ReadAt(page[:], offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return physicalMeta{}, false, err
	}
	if n != len(page) {
		return physicalMeta{}, false, nil
	}
	meta := page[physicalPageHeaderSize:]
	if binary.LittleEndian.Uint32(meta[0:4]) != physicalMetaMagic ||
		binary.LittleEndian.Uint32(meta[4:8]) != physicalMetaVersion {
		return physicalMeta{}, false, nil
	}
	hash := fnv.New64a()
	_, _ = hash.Write(meta[:56])
	if binary.LittleEndian.Uint64(meta[56:64]) != hash.Sum64() {
		return physicalMeta{}, false, nil
	}
	return physicalMeta{
		pageSize:  binary.LittleEndian.Uint32(meta[8:12]),
		highWater: binary.LittleEndian.Uint64(meta[40:48]),
		txid:      binary.LittleEndian.Uint64(meta[48:56]),
	}, true, nil
}

func mapOpenError(err error, created bool) error {
	if errors.Is(err, bbolterrors.ErrTimeout) {
		return ports.NewError(ports.OpenTimeout, err)
	}
	if errors.Is(err, bbolterrors.ErrMaxSizeReached) {
		return ports.NewError(ports.LimitExceeded, err)
	}
	if errors.Is(err, errUnsafePath) {
		return ports.NewError(ports.UnsafePath, err)
	}
	if !created && (errors.Is(err, bbolterrors.ErrInvalid) || errors.Is(err, bbolterrors.ErrInvalidMapping) || errors.Is(err, bbolterrors.ErrVersionMismatch) || errors.Is(err, bbolterrors.ErrChecksum)) {
		return ports.NewError(ports.CorruptStore, err)
	}
	return ports.NewError(ports.OpenFailed, err)
}

func closeDatabaseAfterError(db *bbolt.DB, err error) error {
	if closeErr := db.Close(); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	return err
}

func (s *boltSessionStore) Close() error {
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	if err := s.db.Close(); err != nil {
		s.closeErr = ports.NewError(ports.StorageIO, err)
	}
	return s.closeErr
}

func mapReadError(err error) error {
	if err == nil {
		return nil
	}
	if ports.CodeOf(err) != "" {
		return err
	}
	if errors.Is(err, bbolterrors.ErrMaxSizeReached) {
		return ports.NewError(ports.LimitExceeded, err)
	}
	return ports.NewError(ports.StorageIO, err)
}
