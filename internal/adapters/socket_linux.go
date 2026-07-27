//go:build linux

package adapters

import (
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/bnema/nefertty/internal/ports"
	"golang.org/x/sys/unix"
)

const (
	sessionSocketFilename = "session.sock"
	socketProbeTimeout    = time.Second
)

var (
	errSessionSocketInUse = errors.New("session socket is already in use")
	errNonUnixConnection  = errors.New("connection is not a unix connection")
	errPeerUIDMismatch    = errors.New("peer uid does not match effective uid")
)

type sessionSocket struct {
	listener *net.UnixListener
	dirFD    int
	socketFD int

	closeOnce sync.Once
	closeErr  error
}

func listenSessionSocket() (*sessionSocket, error) {
	dirFD, _, err := openStoreDirectory()
	if err != nil {
		return nil, err
	}
	var existing unix.Stat_t
	err = unix.Fstatat(dirFD, sessionSocketFilename, &existing, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil && !errors.Is(err, unix.ENOENT) {
		return nil, ports.NewError(ports.UnsafePath, closeUnixFD(dirFD, err))
	}
	if err == nil && (existing.Mode&unix.S_IFMT != unix.S_IFSOCK ||
		existing.Uid != uint32(os.Geteuid()) ||
		existing.Mode&0o777 != 0o600) {
		return nil, ports.NewError(ports.UnsafePath, closeUnixFD(dirFD, errUnsafePath))
	}

	bindPath := fmt.Sprintf("/proc/self/fd/%d/%s", dirFD, sessionSocketFilename)
	if err == nil {
		existingFD, existingIdentity, descriptorErr := openPathDescriptorAt(dirFD, sessionSocketFilename)
		if descriptorErr != nil {
			return nil, ports.NewError(ports.UnsafePath, closeUnixFD(dirFD, descriptorErr))
		}
		if existingIdentity != identityFromStat(&existing) {
			cause := closeUnixFD(existingFD, errUnsafePath)
			return nil, ports.NewError(ports.UnsafePath, closeUnixFD(dirFD, cause))
		}
		live, probeErr := probeSessionSocket(bindPath)
		if probeErr != nil {
			cause := closeUnixFD(existingFD, probeErr)
			return nil, ports.NewError(ports.UnsafePath, closeUnixFD(dirFD, cause))
		}
		if live {
			cause := closeUnixFD(existingFD, errSessionSocketInUse)
			return nil, ports.NewError(ports.OpenFailed, closeUnixFD(dirFD, cause))
		}
		unlinked, unlinkErr := unlinkPathAtIfSame(dirFD, sessionSocketFilename, existingIdentity)
		if unlinkErr != nil || !unlinked {
			cause := closeUnixFD(existingFD, errors.Join(errUnsafePath, unlinkErr))
			return nil, ports.NewError(ports.UnsafePath, closeUnixFD(dirFD, cause))
		}
		if closeErr := unix.Close(existingFD); closeErr != nil {
			return nil, ports.NewError(ports.UnsafePath, closeUnixFD(dirFD, closeErr))
		}
	}

	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: bindPath, Net: "unix"})
	if err != nil {
		return nil, ports.NewError(ports.OpenFailed, closeUnixFD(dirFD, err))
	}
	listener.SetUnlinkOnClose(false)
	socketFD, owned, err := openPathDescriptorAt(dirFD, sessionSocketFilename)
	if err != nil {
		if closeErr := listener.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		return nil, ports.NewError(ports.UnsafePath, closeUnixFD(dirFD, err))
	}
	if err = unix.Fchmodat(dirFD, sessionSocketFilename, 0o600, 0); err != nil {
		return nil, closeSessionSocketAfterError(listener, dirFD, socketFD, err)
	}
	var stat unix.Stat_t
	if err = unix.Fstatat(dirFD, sessionSocketFilename, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
		identityFromStat(&stat) != owned ||
		stat.Mode&unix.S_IFMT != unix.S_IFSOCK ||
		stat.Uid != uint32(os.Geteuid()) ||
		stat.Mode&0o777 != 0o600 {
		return nil, closeSessionSocketAfterError(listener, dirFD, socketFD, errors.Join(errUnsafePath, err))
	}
	return &sessionSocket{listener: listener, dirFD: dirFD, socketFD: socketFD}, nil
}

func peerUID(conn *net.UnixConn) (uint32, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var cred *unix.Ucred
	var controlErr error
	if err = raw.Control(func(fd uintptr) {
		cred, controlErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	}); err != nil {
		return 0, err
	}
	if controlErr != nil {
		return 0, controlErr
	}
	if cred == nil {
		return 0, errPeerUIDMismatch
	}
	return cred.Uid, nil
}

func validateSessionPeer(conn net.Conn) error {
	return validatePeerUID(conn, uint32(os.Geteuid()))
}

func validatePeerUID(conn net.Conn, expected uint32) error {
	unixConn, ok := conn.(*net.UnixConn)
	if !ok || unixConn == nil {
		return ports.NewRuntimeError(ports.ProtocolViolation, errNonUnixConnection)
	}
	uid, err := peerUID(unixConn)
	if err != nil {
		return ports.NewRuntimeError(ports.ProtocolViolation, err)
	}
	if uid != expected {
		return ports.NewRuntimeError(ports.ProtocolViolation, errPeerUIDMismatch)
	}
	return nil
}

func probeSessionSocket(path string) (bool, error) {
	conn, err := net.DialTimeout("unix", path, socketProbeTimeout)
	if err == nil {
		return true, conn.Close()
	}
	if errors.Is(err, unix.ECONNREFUSED) {
		return false, nil
	}
	return false, err
}

func closeSessionSocketAfterError(listener *net.UnixListener, dirFD, socketFD int, cause error) error {
	return ports.NewError(ports.UnsafePath, closeOwnedSessionSocket(listener, dirFD, socketFD, cause))
}

func closeOwnedSessionSocket(listener *net.UnixListener, dirFD, socketFD int, cause error) error {
	if closeErr := listener.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		cause = errors.Join(cause, closeErr)
	}
	var stat unix.Stat_t
	if statErr := unix.Fstat(socketFD, &stat); statErr != nil {
		cause = errors.Join(cause, statErr)
	} else if _, unlinkErr := unlinkPathAtIfSame(dirFD, sessionSocketFilename, identityFromStat(&stat)); unlinkErr != nil {
		cause = errors.Join(cause, unlinkErr)
	}
	cause = closeUnixFD(socketFD, cause)
	return closeUnixFD(dirFD, cause)
}

func (s *sessionSocket) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closeErr = closeOwnedSessionSocket(s.listener, s.dirFD, s.socketFD, nil)
	})
	return s.closeErr
}
