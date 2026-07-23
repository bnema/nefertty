package adapters

import (
	"encoding/binary"
	"errors"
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

	// bbolt memory-maps the file and loads its freelist during a writable open.
	// Reject a truncated mapping before bbolt can dereference a page beyond EOF.
	const (
		pageHeaderSize = 16
		metaHeaderSize = 64
		metaMagic      = 0xED0CDAED
		metaVersion    = 2
	)
	var first [metaHeaderSize]byte
	if _, err := file.ReadAt(first[:], 0); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	meta := first[pageHeaderSize:]
	if binary.LittleEndian.Uint32(meta[0:4]) != metaMagic || binary.LittleEndian.Uint32(meta[4:8]) != metaVersion {
		return bbolterrors.ErrInvalid
	}
	pageSize := uint64(binary.LittleEndian.Uint32(meta[8:12]))
	highWater := binary.LittleEndian.Uint64(meta[40:48])
	if pageSize == 0 || highWater < 4 || highWater > uint64(stat.Size)/pageSize {
		return bbolterrors.ErrInvalidMapping
	}
	return nil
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
