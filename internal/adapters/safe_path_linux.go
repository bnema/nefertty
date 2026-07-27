//go:build linux

package adapters

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/bnema/nefertty/internal/ports"
	"golang.org/x/sys/unix"
)

var errUnsafePath = errors.New("unsafe path")

func openStoreDirectory() (int, bool, error) {
	runtime := os.Getenv("XDG_RUNTIME_DIR")
	if runtime == "" || !filepath.IsAbs(runtime) {
		return -1, false, ports.NewError(ports.RuntimeDirUnavailable, nil)
	}
	uid := uint32(os.Geteuid())
	runtimeFD, err := unix.Open(runtime, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return -1, false, ports.NewError(ports.RuntimeDirUnavailable, err)
	}
	var stat unix.Stat_t
	if err = unix.Fstat(runtimeFD, &stat); err != nil {
		err = closeUnixFD(runtimeFD, err)
		return -1, false, ports.NewError(ports.RuntimeDirUnavailable, err)
	}
	var fs unix.Statfs_t
	if err = unix.Fstatfs(runtimeFD, &fs); err != nil {
		err = closeUnixFD(runtimeFD, err)
		return -1, false, ports.NewError(ports.RuntimeDirUnavailable, err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFDIR || stat.Uid != uid || stat.Mode&0o777 != 0o700 || fs.Type != unix.TMPFS_MAGIC {
		err = closeUnixFD(runtimeFD, nil)
		return -1, false, ports.NewError(ports.RuntimeDirUnavailable, err)
	}
	if err = unix.Mkdirat(runtimeFD, "nefertty", 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		err = closeUnixFD(runtimeFD, err)
		return -1, false, ports.NewError(ports.RuntimeDirUnavailable, err)
	}
	dirFD, err := unix.Openat(runtimeFD, "nefertty", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		err = closeUnixFD(runtimeFD, err)
		return -1, false, ports.NewError(ports.UnsafePath, err)
	}
	if err = unix.Close(runtimeFD); err != nil {
		err = closeUnixFD(dirFD, err)
		return -1, false, ports.NewError(ports.OpenFailed, err)
	}
	if err = unix.Fstat(dirFD, &stat); err != nil || stat.Mode&unix.S_IFMT != unix.S_IFDIR || stat.Uid != uid || stat.Mode&0o777 != 0o700 {
		err = closeUnixFD(dirFD, errors.Join(errUnsafePath, err))
		return -1, false, ports.NewError(ports.UnsafePath, err)
	}
	var dbStat unix.Stat_t
	err = unix.Fstatat(dirFD, "session.db", &dbStat, unix.AT_SYMLINK_NOFOLLOW)
	created := errors.Is(err, unix.ENOENT)
	if err != nil && !created {
		err = closeUnixFD(dirFD, err)
		return -1, false, ports.NewError(ports.UnsafePath, err)
	}
	if !created && (dbStat.Mode&unix.S_IFMT != unix.S_IFREG || dbStat.Uid != uid || dbStat.Mode&0o777 != 0o600) {
		err = closeUnixFD(dirFD, errUnsafePath)
		return -1, false, ports.NewError(ports.UnsafePath, err)
	}
	return dirFD, created, nil
}

func openDatabaseAt(dirFD int, exclusive bool, flags int, _ os.FileMode) (*os.File, error) {
	flags |= unix.O_CLOEXEC | unix.O_NOFOLLOW
	if exclusive {
		flags |= unix.O_EXCL
	}
	fd, err := unix.Openat(dirFD, "session.db", flags, 0o600)
	if err != nil {
		return nil, err
	}
	var stat unix.Stat_t
	if err = unix.Fstat(fd, &stat); err != nil || stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Uid != uint32(os.Geteuid()) || stat.Mode&0o777 != 0o600 {
		return nil, closeUnixFD(fd, errors.Join(errUnsafePath, err))
	}
	return os.NewFile(uintptr(fd), "session.db"), nil
}

type pathIdentity struct {
	device uint64
	inode  uint64
}

func identityFromStat(stat *unix.Stat_t) pathIdentity {
	return pathIdentity{device: uint64(stat.Dev), inode: stat.Ino}
}

func openPathDescriptorAt(dirFD int, name string) (int, pathIdentity, error) {
	fd, err := unix.Openat(dirFD, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return -1, pathIdentity{}, err
	}
	var stat unix.Stat_t
	if err = unix.Fstat(fd, &stat); err != nil {
		return -1, pathIdentity{}, closeUnixFD(fd, err)
	}
	return fd, identityFromStat(&stat), nil
}

func unlinkPathAtIfSame(dirFD int, name string, owned pathIdentity) (bool, error) {
	var current unix.Stat_t
	if err := unix.Fstatat(dirFD, name, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return false, nil
		}
		return false, err
	}
	if identityFromStat(&current) != owned {
		return false, nil
	}
	if err := unix.Unlinkat(dirFD, name, 0); err != nil {
		return false, err
	}
	return true, nil
}

func closeUnixFD(fd int, cause error) error {
	if closeErr := unix.Close(fd); closeErr != nil {
		return errors.Join(cause, closeErr)
	}
	return cause
}
