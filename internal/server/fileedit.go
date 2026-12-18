package server

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

const maxEditableFileSize = 4 * 1024 * 1024

var instructionVariantPattern = regexp.MustCompile(`^AGENTS\.[^/\\\x00]+\.md$`)

func resolveEditablePath(path string) (string, error) {
	if path == "" {
		return "", errors.New("path is required")
	}
	if path == "~" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		return filepath.Clean(home), nil
	}
	if strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		return filepath.Clean(filepath.Join(home, path[2:])), nil
	}
	return filepath.Abs(path)
}

func decodeEditableUTF8(data []byte, path string) (string, error) {
	for _, b := range data {
		if b == 0 {
			return "", errors.New("Cannot edit a binary file: " + path)
		}
	}
	if !utf8.Valid(data) {
		return "", errors.New("File is not valid UTF-8: " + path)
	}
	return string(data), nil
}

func readEditableFile(path string) (map[string]any, error) {
	resolved, err := resolveEditablePath(path)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]any{"path": resolved, "exists": false, "content": ""}, nil
		}
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("Not a regular file: " + resolved)
	}
	if info.Size() > maxEditableFileSize {
		return nil, errors.New("File is too large to edit (4 MiB maximum).")
	}
	data, err := os.ReadFile(resolved)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != info.Size() {
		return nil, errors.New("File changed while opening. Please reopen it.")
	}
	if len(data) > maxEditableFileSize {
		return nil, errors.New("File is too large to edit (4 MiB maximum).")
	}
	content, err := decodeEditableUTF8(data, resolved)
	if err != nil {
		return nil, err
	}
	return map[string]any{"path": resolved, "exists": true, "content": content}, nil
}

// locateWriteTarget follows symlinks so writes land on the real target while
// preserving the link itself.
func locateWriteTarget(resolved string) (target string, mode os.FileMode, hasMode bool, err error) {
	target = resolved
	for hop := 0; ; hop++ {
		info, statErr := os.Lstat(target)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				return target, 0, false, nil
			}
			return "", 0, false, statErr
		}
		if info.Mode()&os.ModeSymlink == 0 {
			if !info.Mode().IsRegular() {
				return "", 0, false, errors.New("Not a regular file: " + resolved)
			}
			return target, info.Mode().Perm(), true, nil
		}
		if hop == 40 {
			return "", 0, false, errors.New("Too many levels of symbolic links: " + resolved)
		}
		link, readErr := os.Readlink(target)
		if readErr != nil {
			return "", 0, false, readErr
		}
		if filepath.IsAbs(link) {
			target = link
		} else {
			target = filepath.Dir(target) + string(filepath.Separator) + link
		}
	}
}

func writeEditableFile(path, content string) (map[string]any, error) {
	resolved, err := resolveEditablePath(path)
	if err != nil {
		return nil, err
	}
	if len(content) > maxEditableFileSize {
		return nil, errors.New("File is too large to edit (4 MiB maximum).")
	}
	if strings.IndexByte(content, 0) >= 0 {
		return nil, errors.New("Cannot save binary content in the text editor.")
	}
	target, mode, hasMode, err := locateWriteTarget(resolved)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	tmp, err := os.CreateTemp(dir, ".*.tmp")
	if err != nil {
		return nil, err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	fileMode := os.FileMode(0o666 &^ umaskGuess())
	if hasMode {
		fileMode = mode
	}
	if _, err := tmp.WriteString(content); err != nil {
		_ = tmp.Close()
		return nil, err
	}
	if err := tmp.Close(); err != nil {
		return nil, err
	}
	if hasMode {
		_ = os.Chmod(tmpName, mode)
	} else {
		_ = os.Chmod(tmpName, fileMode)
	}
	if err := os.Rename(tmpName, target); err != nil {
		return nil, err
	}
	cleanup = false
	return map[string]any{"path": resolved}, nil
}

func umaskGuess() os.FileMode { return 0o022 }

func listInstructionVariants(workspacePath string) (map[string]any, error) {
	resolved, err := resolveEditablePath(workspacePath)
	if err != nil {
		return nil, err
	}
	root, err := filepath.EvalSymlinks(resolved)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	variants := map[string]string{}
	for _, entry := range entries {
		name := entry.Name()
		if !instructionVariantPattern.MatchString(name) {
			continue
		}
		path := filepath.Join(root, name)
		if entry.Type().IsRegular() {
			variants[path] = name
		} else if entry.Type()&os.ModeSymlink != 0 {
			target, err := filepath.EvalSymlinks(path)
			if err != nil {
				continue
			}
			if _, exists := variants[target]; exists {
				continue
			}
			if info, err := os.Stat(target); err == nil && info.Mode().IsRegular() {
				variants[target] = name
			}
		}
	}
	if base, err := filepath.EvalSymlinks(filepath.Join(root, "AGENTS.md")); err == nil {
		delete(variants, base)
	}
	names := make([]string, 0, len(variants))
	for _, name := range variants {
		names = append(names, name)
	}
	sort.Strings(names)
	return map[string]any{"names": names}, nil
}
