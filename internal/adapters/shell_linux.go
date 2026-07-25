//go:build linux

package adapters

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/moby/sys/user"
)

type shellSpec struct {
	Path string
	Home string
	Args []string
	Env  []string
}

type statFile func(string) (fs.FileInfo, error)

func resolveShell(
	lookup func(int) (user.User, error),
	stat statFile,
	uid int,
	baseEnv []string,
) (shellSpec, error) {
	account, err := lookup(uid)
	if err != nil {
		return shellSpec{}, fmt.Errorf("lookup effective uid %d: %w", uid, err)
	}
	if account.Name == "" {
		return shellSpec{}, fmt.Errorf("passwd entry for uid %d has an empty username", uid)
	}
	if account.Home == "" || !filepath.IsAbs(account.Home) {
		return shellSpec{}, fmt.Errorf("passwd entry for uid %d has invalid home %q", uid, account.Home)
	}
	homeInfo, err := stat(account.Home)
	if err != nil {
		return shellSpec{}, fmt.Errorf("stat home %q: %w", account.Home, err)
	}
	if !homeInfo.IsDir() {
		return shellSpec{}, fmt.Errorf("home %q is not a directory", account.Home)
	}
	if account.Shell == "" || !filepath.IsAbs(account.Shell) {
		return shellSpec{}, fmt.Errorf("passwd entry for uid %d has invalid shell %q", uid, account.Shell)
	}
	shellInfo, err := stat(account.Shell)
	if err != nil {
		return shellSpec{}, fmt.Errorf("stat shell %q: %w", account.Shell, err)
	}
	if !shellInfo.Mode().IsRegular() {
		return shellSpec{}, fmt.Errorf("shell %q is not a regular file", account.Shell)
	}
	if shellInfo.Mode().Perm()&0o111 == 0 {
		return shellSpec{}, fmt.Errorf("shell %q is not executable", account.Shell)
	}

	replacements := []string{
		"HOME=" + account.Home,
		"USER=" + account.Name,
		"LOGNAME=" + account.Name,
		"SHELL=" + account.Shell,
		"TERM=xterm-256color",
		"TERM_PROGRAM=nefertty",
	}
	replaced := make(map[string]struct{}, len(replacements))
	for _, entry := range replacements {
		key, _, _ := strings.Cut(entry, "=")
		replaced[key] = struct{}{}
	}
	env := make([]string, 0, len(baseEnv)+len(replacements))
	for _, entry := range baseEnv {
		key, _, ok := strings.Cut(entry, "=")
		if _, replace := replaced[key]; ok && replace {
			continue
		}
		env = append(env, entry)
	}
	env = append(env, replacements...)

	return shellSpec{
		Path: account.Shell,
		Home: account.Home,
		Args: []string{"-" + filepath.Base(account.Shell)},
		Env:  env,
	}, nil
}
