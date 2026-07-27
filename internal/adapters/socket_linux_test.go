//go:build linux

package adapters

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bnema/nefertty/internal/ports"
)

func TestSessionSocketRejectsUnsafeExistingPath(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(*testing.T, string)
	}{
		{name: "symlink", arrange: func(t *testing.T, path string) {
			target := filepath.Join(filepath.Dir(path), "target")
			if err := os.WriteFile(target, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, path); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "regular file", arrange: func(t *testing.T, path string) {
			if err := os.WriteFile(path, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "directory", arrange: func(t *testing.T, path string) {
			if err := os.Mkdir(path, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "socket with permissive mode", arrange: func(t *testing.T, path string) {
			leaveStaleUnixSocket(t, path, 0o660)
		}},
		{name: "datagram socket", arrange: func(t *testing.T, path string) {
			conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, 0o600); err != nil {
				_ = conn.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = conn.Close()
				_ = os.Remove(path)
			})
		}},
		{name: "socket owned by another uid", arrange: func(t *testing.T, path string) {
			leaveStaleUnixSocket(t, path, 0o600)
			chownSocketToDifferentUID(t, path)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			sessionDir := filepath.Join(runtime, "nefertty")
			if err := os.Mkdir(sessionDir, 0o700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(sessionDir, sessionSocketFilename)
			tt.arrange(t, path)
			t.Setenv("XDG_RUNTIME_DIR", runtime)

			socket, err := listenSessionSocket()
			if socket != nil {
				_ = socket.Close()
				t.Fatal("listenSessionSocket accepted an unsafe existing path")
			}
			if ports.CodeOf(err) != ports.UnsafePath {
				t.Fatalf("code=%q err=%v want=%q", ports.CodeOf(err), err, ports.UnsafePath)
			}
			if _, err := os.Lstat(path); err != nil {
				t.Fatalf("unsafe path was removed: %v", err)
			}
		})
	}
}

func TestSessionSocketRejectsInsecureParent(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(*testing.T, string)
		want    ports.ErrorCode
	}{
		{name: "runtime directory is group accessible", arrange: func(t *testing.T, runtime string) {
			if err := os.Chmod(runtime, 0o750); err != nil {
				t.Fatal(err)
			}
		}, want: ports.RuntimeDirUnavailable},
		{name: "product directory is group accessible", arrange: func(t *testing.T, runtime string) {
			if err := os.Mkdir(filepath.Join(runtime, "nefertty"), 0o750); err != nil {
				t.Fatal(err)
			}
		}, want: ports.UnsafePath},
		{name: "product directory is a symlink", arrange: func(t *testing.T, runtime string) {
			target := filepath.Join(runtime, "target")
			if err := os.Mkdir(target, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(runtime, "nefertty")); err != nil {
				t.Fatal(err)
			}
		}, want: ports.UnsafePath},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			tt.arrange(t, runtime)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			socket, err := listenSessionSocket()
			if socket != nil {
				_ = socket.Close()
				t.Fatal("listenSessionSocket accepted an insecure parent")
			}
			if ports.CodeOf(err) != tt.want {
				t.Fatalf("code=%q err=%v want=%q", ports.CodeOf(err), err, tt.want)
			}
		})
	}
}

func TestSessionSocketHandlesExistingServer(t *testing.T) {
	tests := []struct {
		name       string
		arrange    func(*testing.T, string)
		wantListen bool
	}{
		{name: "stale socket is removed", arrange: func(t *testing.T, path string) {
			leaveStaleUnixSocket(t, path, 0o600)
		}, wantListen: true},
		{name: "live socket is preserved", arrange: func(t *testing.T, path string) {
			listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
			if err != nil {
				t.Fatal(err)
			}
			listener.SetUnlinkOnClose(false)
			if err := os.Chmod(path, 0o600); err != nil {
				_ = listener.Close()
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = listener.Close()
				_ = os.Remove(path)
			})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			sessionDir := filepath.Join(runtime, "nefertty")
			if err := os.Mkdir(sessionDir, 0o700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(sessionDir, sessionSocketFilename)
			tt.arrange(t, path)
			t.Setenv("XDG_RUNTIME_DIR", runtime)

			socket, err := listenSessionSocket()
			if tt.wantListen {
				if err != nil {
					t.Fatalf("listenSessionSocket: %v", err)
				}
				if closeErr := socket.Close(); closeErr != nil {
					t.Fatalf("close session socket: %v", closeErr)
				}
				return
			}
			if socket != nil {
				_ = socket.Close()
				t.Fatal("listenSessionSocket replaced a live server")
			}
			if err == nil {
				t.Fatal("listenSessionSocket returned nil error for a live server")
			}
			conn, dialErr := net.DialTimeout("unix", path, time.Second)
			if dialErr != nil {
				t.Fatalf("live server was removed: %v", dialErr)
			}
			_ = conn.Close()
		})
	}
}

func TestSessionSocketPeerCredentials(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "kernel reports effective uid", run: func(t *testing.T) {
			socket, server, client := realSessionSocketPair(t)
			t.Cleanup(func() { _ = socket.Close() })
			t.Cleanup(func() { _ = server.Close() })
			t.Cleanup(func() { _ = client.Close() })

			uid, err := peerUID(server)
			if err != nil {
				t.Fatalf("peerUID: %v", err)
			}
			if uid != uint32(os.Geteuid()) {
				t.Fatalf("peer uid=%d want effective uid=%d", uid, os.Geteuid())
			}
			if err := validateSessionPeer(server); err != nil {
				t.Fatalf("validateSessionPeer: %v", err)
			}
		}},
		{name: "kernel uid mismatch is rejected", run: func(t *testing.T) {
			socket, server, client := realSessionSocketPair(t)
			t.Cleanup(func() { _ = socket.Close() })
			t.Cleanup(func() { _ = server.Close() })
			t.Cleanup(func() { _ = client.Close() })

			wrongUID := uint32(os.Geteuid()) ^ 1
			err := validatePeerUID(server, wrongUID)
			if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
				t.Fatalf("code=%v err=%v want=%v", ports.RuntimeCodeOf(err), err, ports.ProtocolViolation)
			}
		}},
		{name: "non unix connection is rejected", run: func(t *testing.T) {
			server, client := net.Pipe()
			t.Cleanup(func() { _ = server.Close() })
			t.Cleanup(func() { _ = client.Close() })
			err := validateSessionPeer(server)
			if ports.RuntimeCodeOf(err) != ports.ProtocolViolation {
				t.Fatalf("code=%v err=%v want=%v", ports.RuntimeCodeOf(err), err, ports.ProtocolViolation)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.run(t)
		})
	}
}

func TestSessionSocketCleanupPreservesReplacement(t *testing.T) {
	tests := []struct {
		name         string
		wantDistinct bool
	}{
		{name: "different device inode at socket path is preserved", wantDistinct: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			socket, err := listenSessionSocket()
			if err != nil {
				t.Fatalf("listenSessionSocket: %v", err)
			}
			path := filepath.Join(runtime, "nefertty", sessionSocketFilename)
			ownedPath := filepath.Join(runtime, "nefertty", "owned.sock")
			if err := os.Rename(path, ownedPath); err != nil {
				t.Fatalf("move owned socket: %v", err)
			}
			replacement, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
			if err != nil {
				t.Fatalf("listen on replacement: %v", err)
			}
			replacement.SetUnlinkOnClose(false)
			t.Cleanup(func() {
				_ = replacement.Close()
				_ = os.Remove(path)
			})
			if err := os.Chmod(path, 0o600); err != nil {
				t.Fatalf("chmod replacement: %v", err)
			}
			ownedInfo, err := os.Lstat(ownedPath)
			if err != nil {
				t.Fatalf("lstat owned socket: %v", err)
			}
			replacementInfo, err := os.Lstat(path)
			if err != nil {
				t.Fatalf("lstat replacement: %v", err)
			}
			ownedStat := ownedInfo.Sys().(*syscall.Stat_t)
			replacementStat := replacementInfo.Sys().(*syscall.Stat_t)
			distinct := ownedStat.Dev != replacementStat.Dev || ownedStat.Ino != replacementStat.Ino
			if distinct != tt.wantDistinct {
				t.Fatalf("replacement identity distinct = %v, want %v", distinct, tt.wantDistinct)
			}

			if err := socket.Close(); err != nil {
				t.Fatalf("close session socket: %v", err)
			}
			conn, err := net.DialTimeout("unix", path, time.Second)
			if err != nil {
				t.Fatalf("replacement was removed: %v", err)
			}
			_ = conn.Close()
		})
	}
}

func TestSessionSocketListenerCloseRetainsInode(t *testing.T) {
	tests := []struct {
		name        string
		wantRemoved bool
	}{
		{name: "listener stop is separate from owned path cleanup", wantRemoved: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", runtime)
			socket, err := listenSessionSocket()
			if err != nil {
				t.Fatalf("listenSessionSocket: %v", err)
			}
			path := filepath.Join(runtime, "nefertty", sessionSocketFilename)
			if err := socket.listener.Close(); err != nil {
				t.Fatalf("close listener: %v", err)
			}
			if _, err := os.Lstat(path); err != nil {
				t.Fatalf("listener close removed owned inode: %v", err)
			}
			if err := socket.Close(); err != nil {
				t.Fatalf("cleanup session socket: %v", err)
			}
			_, err = os.Lstat(path)
			if removed := errors.Is(err, os.ErrNotExist); removed != tt.wantRemoved {
				t.Fatalf("owned inode removed = %v, want %v; error = %v", removed, tt.wantRemoved, err)
			}
		})
	}
}

func TestSessionSocketBindsPrivatePath(t *testing.T) {
	tests := []struct {
		name     string
		wantMode os.FileMode
	}{
		{name: "absent socket is bound with exact private mode", wantMode: 0o600},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtime := newTmpfsRuntime(t)
			t.Setenv("XDG_RUNTIME_DIR", runtime)

			socket, err := listenSessionSocket()
			if err != nil {
				t.Fatalf("listenSessionSocket: %v", err)
			}
			path := filepath.Join(runtime, "nefertty", "session.sock")
			info, err := os.Lstat(path)
			if err != nil {
				t.Fatalf("lstat socket: %v", err)
			}
			if info.Mode().Type() != os.ModeSocket || info.Mode().Perm() != tt.wantMode {
				t.Fatalf("socket mode=%v want socket %04o", info.Mode(), tt.wantMode)
			}

			conn, err := net.DialTimeout("unix", path, time.Second)
			if err != nil {
				t.Fatalf("dial socket: %v", err)
			}
			if err := conn.Close(); err != nil {
				t.Fatalf("close client: %v", err)
			}
			if err := socket.Close(); err != nil {
				t.Fatalf("close session socket: %v", err)
			}
			if err := socket.Close(); err != nil {
				t.Fatalf("second close session socket: %v", err)
			}
			if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("socket remains after close: %v", err)
			}
		})
	}
}

func realSessionSocketPair(t *testing.T) (*sessionSocket, *net.UnixConn, *net.UnixConn) {
	t.Helper()
	runtime := newTmpfsRuntime(t)
	t.Setenv("XDG_RUNTIME_DIR", runtime)
	socket, err := listenSessionSocket()
	if err != nil {
		t.Fatalf("listenSessionSocket: %v", err)
	}
	path := filepath.Join(runtime, "nefertty", sessionSocketFilename)
	client, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		_ = socket.Close()
		t.Fatalf("dial unix: %v", err)
	}
	if err := socket.listener.SetDeadline(time.Now().Add(time.Second)); err != nil {
		_ = client.Close()
		_ = socket.Close()
		t.Fatalf("set listener deadline: %v", err)
	}
	server, err := socket.listener.AcceptUnix()
	if err != nil {
		_ = client.Close()
		_ = socket.Close()
		t.Fatalf("accept unix: %v", err)
	}
	return socket, server, client
}

func chownSocketToDifferentUID(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("%s has unsupported stat metadata", path)
	}
	uid := 65534
	if uid == os.Geteuid() {
		uid = 65533
	}
	if err := os.Chown(path, uid, int(stat.Gid)); err != nil {
		if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
			t.Skipf("CAP_CHOWN unavailable: cannot chown socket to different UID: %v", err)
		}
		t.Fatalf("chown socket to different UID: %v", err)
	}
	t.Cleanup(func() { _ = os.Chown(path, int(stat.Uid), int(stat.Gid)) })
}

func leaveStaleUnixSocket(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("create stale socket: %v", err)
	}
	listener.SetUnlinkOnClose(false)
	if err := os.Chmod(path, mode); err != nil {
		_ = listener.Close()
		t.Fatalf("chmod stale socket: %v", err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("close stale socket: %v", err)
	}
}
