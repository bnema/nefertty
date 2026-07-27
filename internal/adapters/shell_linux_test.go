//go:build linux

package adapters

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/moby/sys/user"
)

func TestShellResolver(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	if err := os.Mkdir(home, 0o700); err != nil {
		t.Fatal(err)
	}
	shell := filepath.Join(root, "test-shell")
	if err := os.WriteFile(shell, []byte("#!/bin/sh\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	nonExecutable := filepath.Join(root, "non-executable")
	if err := os.WriteFile(nonExecutable, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	lookupErr := errors.New("passwd unavailable")
	tests := []struct {
		name      string
		account   user.User
		lookupErr error
		wantErr   bool
	}{
		{name: "lookup failure", lookupErr: lookupErr, wantErr: true},
		{name: "empty username", account: user.User{Home: home, Shell: shell}, wantErr: true},
		{name: "relative home", account: user.User{Name: "alice", Home: "home", Shell: shell}, wantErr: true},
		{name: "missing home", account: user.User{Name: "alice", Home: filepath.Join(root, "missing"), Shell: shell}, wantErr: true},
		{name: "home is not directory", account: user.User{Name: "alice", Home: shell, Shell: shell}, wantErr: true},
		{name: "empty shell", account: user.User{Name: "alice", Home: home}, wantErr: true},
		{name: "relative shell", account: user.User{Name: "alice", Home: home, Shell: "bin/sh"}, wantErr: true},
		{name: "missing shell", account: user.User{Name: "alice", Home: home, Shell: filepath.Join(root, "missing")}, wantErr: true},
		{name: "shell is directory", account: user.User{Name: "alice", Home: home, Shell: home}, wantErr: true},
		{name: "shell is not executable", account: user.User{Name: "alice", Home: home, Shell: nonExecutable}, wantErr: true},
		{name: "valid", account: user.User{Name: "alice", Home: home, Shell: shell}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lookup := func(uid int) (user.User, error) {
				if uid != 42 {
					t.Fatalf("uid = %d, want 42", uid)
				}
				return test.account, test.lookupErr
			}
			baseEnv := []string{
				"KEEP=first",
				"HOME=old-home",
				"USER=old-user",
				"HOME=duplicate-home",
				"LOGNAME=old-logname",
				"SHELL=/from/environment",
				"TERM=old-term",
				"TERM_PROGRAM=old-program",
				"KEEP=second",
			}

			got, err := resolveShell(lookup, os.Stat, 42, baseEnv)
			if test.wantErr {
				if err == nil {
					t.Fatal("resolveShell() error = nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveShell() error = %v", err)
			}
			if got.Path != shell || got.Home != home {
				t.Fatalf("resolveShell() path/home = %q/%q, want %q/%q", got.Path, got.Home, shell, home)
			}
			if want := []string{"-test-shell"}; !reflect.DeepEqual(got.Args, want) {
				t.Fatalf("resolveShell() args = %q, want %q", got.Args, want)
			}
			wantEnv := []string{
				"KEEP=first",
				"KEEP=second",
				"HOME=" + home,
				"USER=alice",
				"LOGNAME=alice",
				"SHELL=" + shell,
				"TERM=xterm-256color",
				"TERM_PROGRAM=nefertty",
			}
			if !reflect.DeepEqual(got.Env, wantEnv) {
				t.Fatalf("resolveShell() env = %q, want %q", got.Env, wantEnv)
			}
			for _, key := range []string{"HOME", "USER", "LOGNAME", "SHELL", "TERM", "TERM_PROGRAM"} {
				count := 0
				for _, entry := range got.Env {
					if strings.HasPrefix(entry, key+"=") {
						count++
					}
				}
				if count != 1 {
					t.Fatalf("environment contains %d entries for %s, want 1", count, key)
				}
			}
		})
	}
}
