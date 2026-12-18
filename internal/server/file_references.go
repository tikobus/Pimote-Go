package server

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"pimote/internal/protocol"
)

const (
	maxFileRefResults = 50
	fdTimeout         = 5 * time.Second
	fdNullCacheTTL    = 10 * time.Second
)

var (
	fdCacheMu     sync.Mutex
	fdCachePath   string
	fdCacheResult string
	fdCacheExpiry time.Time
	fdCacheSet    bool
)

func fdSearchDirs() []string {
	home := ""
	if u, err := user.Current(); err == nil {
		home = u.HomeDir
	}
	if home == "" {
		home = os.Getenv("HOME")
	}
	pathDirs := []string{}
	for _, d := range filepath.SplitList(os.Getenv("PATH")) {
		if d != "" {
			pathDirs = append(pathDirs, d)
		}
	}
	extra := []string{
		filepath.Join(home, ".pi", "agent", "bin"),
		filepath.Join(home, ".cargo", "bin"),
		filepath.Join(home, ".local", "bin"),
		"/usr/local/bin",
		"/usr/bin",
		"/opt/homebrew/bin",
	}
	return append(pathDirs, extra...)
}

func probeFdPath(dirs []string) string {
	for _, dir := range dirs {
		for _, name := range []string{"fd", "fdfind"} {
			candidate := filepath.Join(dir, name)
			info, err := os.Stat(candidate)
			if err != nil || info.IsDir() {
				continue
			}
			if info.Mode()&0o111 != 0 {
				return candidate
			}
		}
	}
	return ""
}

// resolveFdPath mirrors the reference resolveFdPath: probe PATH plus common
// install directories for fd/fdfind, memoizing misses for ten seconds.
func resolveFdPath() string {
	pathEnv := os.Getenv("PATH")
	now := time.Now()
	fdCacheMu.Lock()
	if fdCacheSet && fdCachePath == pathEnv && (fdCacheResult != "" || now.Before(fdCacheExpiry)) {
		res := fdCacheResult
		fdCacheMu.Unlock()
		return res
	}
	fdCacheMu.Unlock()

	result := probeFdPath(fdSearchDirs())
	fdCacheMu.Lock()
	fdCachePath = pathEnv
	fdCacheResult = result
	if result == "" {
		fdCacheExpiry = now.Add(fdNullCacheTTL)
	}
	fdCacheSet = true
	fdCacheMu.Unlock()
	return result
}

type fileRefPrefix struct {
	quoted bool
	scope  string
	query  string
}

func parseFileRefPrefix(prefix string) fileRefPrefix {
	rest := strings.TrimPrefix(prefix, "@")
	quoted := false
	if strings.HasPrefix(rest, "\"") {
		quoted = true
		rest = rest[1:]
	}
	lastSlash := strings.LastIndex(rest, "/")
	if lastSlash == -1 {
		return fileRefPrefix{quoted: quoted, scope: "", query: rest}
	}
	return fileRefPrefix{quoted: quoted, scope: rest[:lastSlash+1], query: rest[lastSlash+1:]}
}

func resolveFileRefBaseDir(scope, cwd string) string {
	if strings.HasPrefix(scope, "~/") {
		home := os.Getenv("HOME")
		if u, err := user.Current(); err == nil && u.HomeDir != "" {
			home = u.HomeDir
		}
		return filepath.Join(home, scope[1:])
	}
	if filepath.IsAbs(scope) {
		return filepath.Clean(scope)
	}
	return filepath.Clean(filepath.Join(cwd, scope))
}

func mapFileRefLine(line, scope string, quoted bool) protocol.AutocompleteItem {
	path := scope + line
	needsQuote := quoted || strings.ContainsAny(path, " \t\r\n")
	value := "@" + path
	if needsQuote {
		value = "@\"" + path + "\""
	}
	return protocol.AutocompleteItem{Value: value, Label: line}
}

func runFdFileRefs(cwd, prefix string) ([]protocol.AutocompleteItem, bool) {
	query := parseFileRefPrefix(prefix)
	baseDir := resolveFileRefBaseDir(query.scope, cwd)
	fdPath := resolveFdPath()
	if fdPath == "" {
		fdPath = "fd"
	}
	args := []string{
		"--fixed-strings",
		"--print0",
		"--type", "f",
		"--type", "d",
		"--hidden",
		"--follow",
		"--exclude", ".git",
		"--max-results", "50",
		"--base-directory", baseDir,
	}
	if query.query != "" {
		args = append(args, "--", query.query)
	}
	ctx, cancel := context.WithTimeout(context.Background(), fdTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, fdPath, args...)
	out, err := cmd.Output()
	if err != nil {
		var execErr *exec.Error
		if errors.As(err, &execErr) && (errors.Is(execErr.Err, os.ErrNotExist) || errors.Is(execErr.Err, exec.ErrNotFound)) {
			return []protocol.AutocompleteItem{}, false
		}
		return []protocol.AutocompleteItem{}, true
	}
	items := make([]protocol.AutocompleteItem, 0)
	for _, raw := range strings.Split(string(out), "\x00") {
		if raw == "" {
			continue
		}
		line := strings.TrimPrefix(raw, "./")
		items = append(items, mapFileRefLine(line, query.scope, query.quoted))
	}
	return items, true
}
