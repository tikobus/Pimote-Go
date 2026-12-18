package store

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"pimote/internal/protocol"
)

// PrunedBasenames are never entered while descending below a root.
var PrunedBasenames = map[string]bool{
	"node_modules": true,
	".git":         true,
	"dist":         true,
	"build":        true,
	"target":       true,
	".venv":        true,
	".cache":       true,
	"__pycache__":  true,
	".next":        true,
	".turbo":       true,
	".gradle":      true,
	"coverage":     true,
	".pnpm-store":  true,
}

// RegistryDocument is Pimote's workspace curation layer.
type RegistryDocument struct {
	Version   int                         `json:"version"`
	Overrides map[string]RegistryOverride `json:"overrides"`
}

// RegistryOverride stores favorite/archived/tags for one workspace path.
type RegistryOverride struct {
	Favorite *bool     `json:"favorite,omitempty"`
	Archived *bool     `json:"archived,omitempty"`
	Tags     *[]string `json:"tags,omitempty"`
}

// RegistryPath returns the registry.json location for a state dir.
func RegistryPath(stateDir string) string {
	return filepath.Join(stateDir, "projects", "registry.json")
}

// ReadRegistry loads registry.json, returning an empty document when absent.
func ReadRegistry(path string) RegistryDocument {
	doc := RegistryDocument{Version: 1, Overrides: map[string]RegistryOverride{}}
	data, err := os.ReadFile(path)
	if err != nil {
		return doc
	}
	var parsed RegistryDocument
	if err := json.Unmarshal(data, &parsed); err != nil {
		return doc
	}
	if parsed.Overrides == nil {
		parsed.Overrides = map[string]RegistryOverride{}
	}
	if parsed.Version == 0 {
		parsed.Version = 1
	}
	return parsed
}

// WriteRegistry saves registry.json atomically.
func WriteRegistry(path string, doc RegistryDocument) error {
	if doc.Version == 0 {
		doc.Version = 1
	}
	if doc.Overrides == nil {
		doc.Overrides = map[string]RegistryOverride{}
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

type scannedWorkspace struct {
	Path          string
	Name          string
	Nature        string
	Persona       *protocol.PersonaInfo
	ShortcutCount int
}

type scanner struct {
	visits      int
	visitBudget int
	seen        map[string]bool
	out         []scannedWorkspace
	managerRoot string
}

func isWithin(child, parent string) bool {
	if child == parent {
		return true
	}
	rel, err := filepath.Rel(parent, child)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func parsePersonaMarker(content string) *protocol.PersonaInfo {
	content = strings.ReplaceAll(content, "\r\n", "\n")
	lines := strings.Split(content, "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != "---" {
		return nil
	}
	closeIdx := -1
	for i := 1; i < len(lines); i++ {
		trimmed := strings.TrimRight(lines[i], " \t")
		if trimmed == "---" {
			closeIdx = i
			break
		}
	}
	if closeIdx == -1 {
		return nil
	}
	kind := ""
	name := ""
	desc := ""
	for _, line := range lines[1:closeIdx] {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		idx := strings.Index(line, ":")
		if idx == -1 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])
		val = strings.Trim(val, `"'`)
		switch key {
		case "kind":
			kind = val
		case "name":
			name = val
		case "description":
			desc = val
		}
	}
	if kind != "persona" {
		return nil
	}
	return &protocol.PersonaInfo{Name: name, Description: desc}
}

func (s *scanner) discover(reach, canonical string, ancestors map[string]bool) {
	if s.visits >= s.visitBudget {
		return
	}
	s.visits++
	if s.seen[canonical] {
		return
	}
	if s.managerRoot != "" && isWithin(canonical, s.managerRoot) {
		return
	}
	entries, err := os.ReadDir(reach)
	if err != nil {
		return
	}
	if s.seen[canonical] {
		return
	}
	// Classify: persona marker wins over git.
	if data, err := os.ReadFile(filepath.Join(reach, "AGENTS.md")); err == nil {
		if persona := parsePersonaMarker(string(data)); persona != nil {
			s.seen[canonical] = true
			s.out = append(s.out, scannedWorkspace{
				Path:          canonical,
				Name:          filepath.Base(canonical),
				Nature:        "persona",
				Persona:       persona,
				ShortcutCount: countShortcuts(reach, canonical),
			})
			return
		}
	}
	for _, ent := range entries {
		if ent.Name() == ".git" {
			s.seen[canonical] = true
			s.out = append(s.out, scannedWorkspace{
				Path:          canonical,
				Name:          filepath.Base(canonical),
				Nature:        "code",
				ShortcutCount: countShortcuts(reach, canonical),
			})
			return
		}
	}
	// Not a workspace: descend through folders.
	for _, ent := range entries {
		name := ent.Name()
		if PrunedBasenames[name] {
			continue
		}
		childReach := filepath.Join(reach, name)
		isDir := ent.IsDir()
		isSymlink := ent.Type()&os.ModeSymlink != 0
		if !isDir && !isSymlink {
			continue
		}
		childCanonical := filepath.Join(canonical, name)
		if isSymlink {
			resolved, err := filepath.EvalSymlinks(childReach)
			if err != nil {
				continue
			}
			info, err := os.Stat(resolved)
			if err != nil || !info.IsDir() {
				continue
			}
			childCanonical = resolved
		} else {
			// Ensure real directory.
			info, err := os.Stat(childReach)
			if err != nil || !info.IsDir() {
				continue
			}
		}
		if ancestors[childCanonical] {
			continue
		}
		next := make(map[string]bool, len(ancestors)+1)
		for k, v := range ancestors {
			next[k] = v
		}
		next[childCanonical] = true
		s.discover(childReach, childCanonical, next)
	}
}

func countShortcuts(reach, canonical string) int {
	entries, err := os.ReadDir(reach)
	if err != nil {
		return 0
	}
	count := 0
	for _, ent := range entries {
		if ent.Type()&os.ModeSymlink == 0 {
			continue
		}
		target, err := filepath.EvalSymlinks(filepath.Join(reach, ent.Name()))
		if err != nil {
			continue
		}
		info, err := os.Stat(target)
		if err != nil || !info.IsDir() {
			continue
		}
		if target == canonical || isWithin(target, canonical) {
			continue
		}
		count++
	}
	return count
}

// ScanWorkspaces discovers workspaces under roots, excluding managerRoot.
func ScanWorkspaces(roots []string, managerRoot string, registryPath string) []protocol.WorkspaceInfo {
	doc := ReadRegistry(registryPath)
	seenRoots := map[string]bool{}
	var raw []scannedWorkspace
	active := map[string]bool{}
	for _, root := range roots {
		if root == "" {
			continue
		}
		abs := ResolvePath(root)
		if seenRoots[abs] {
			continue
		}
		seenRoots[abs] = true
		canonical, err := filepath.EvalSymlinks(abs)
		if err != nil {
			continue
		}
		sc := &scanner{
			visitBudget: 50000,
			seen:        map[string]bool{},
			managerRoot: ResolvePath(managerRoot),
		}
		if mr, err := filepath.EvalSymlinks(sc.managerRoot); err == nil {
			sc.managerRoot = mr
		}
		sc.discover(abs, canonical, map[string]bool{canonical: true})
		for _, ws := range sc.out {
			if active[ws.Path] {
				continue
			}
			active[ws.Path] = true
			raw = append(raw, ws)
		}
	}
	return rawToWorkspaceInfos(raw, doc, registryPath)
}

func rawToWorkspaceInfos(raw []scannedWorkspace, doc RegistryDocument, registryPath string) []protocol.WorkspaceInfo {
	store := &Store{SessionsDir: filepath.Dir(registryPath)}
	_ = store
	out := make([]protocol.WorkspaceInfo, 0, len(raw))
	for _, ws := range raw {
		override := doc.Overrides[ws.Path]
		info := protocol.WorkspaceInfo{
			Path:          ws.Path,
			Name:          ws.Name,
			Nature:        ws.Nature,
			Persona:       ws.Persona,
			ShortcutCount: ws.ShortcutCount,
			Tags:          []string{},
		}
		if override.Favorite != nil {
			info.Favorite = *override.Favorite
		}
		if override.Archived != nil {
			info.Archived = *override.Archived
		}
		if override.Tags != nil {
			info.Tags = append([]string{}, (*override.Tags)...)
		}
		if ws.Nature == "code" {
			repo := gitRepoInfo(ws.Path)
			info.Repo = repo
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Favorite != out[j].Favorite {
			return out[i].Favorite
		}
		return strings.ToLower(out[i].Name) < strings.ToLower(out[j].Name)
	})
	return out
}

func gitRepoInfo(path string) *protocol.RepoInfo {
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", "status", "--porcelain=v2", "--branch")
	cmd.Dir = path
	out, err := cmd.Output()
	repo := &protocol.RepoInfo{
		Path: path,
		Name: filepath.Base(path),
	}
	if err != nil {
		return repo
	}
	sc := bufio.NewScanner(strings.NewReader(string(out)))
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "# branch.head "):
			head := strings.TrimPrefix(line, "# branch.head ")
			if head != "(detached)" && head != "" {
				repo.Branch = &head
			}
		case strings.HasPrefix(line, "# branch.ab "):
			// "# branch.ab +A -B"
			rest := strings.TrimPrefix(line, "# branch.ab ")
			parts := strings.Fields(rest)
			for _, p := range parts {
				if strings.HasPrefix(p, "+") {
					for _, ch := range p[1:] {
						repo.Ahead = repo.Ahead*10 + int(ch-'0')
					}
				} else if strings.HasPrefix(p, "-") {
					for _, ch := range p[1:] {
						repo.Behind = repo.Behind*10 + int(ch-'0')
					}
				}
			}
		case line != "" && !strings.HasPrefix(line, "#"):
			repo.Dirty = true
		}
	}
	return repo
}

// UpdateWorkspaceOverride patches the registry override for one workspace path.
func UpdateWorkspaceOverride(registryPath, path string, patch map[string]any) error {
	doc := ReadRegistry(registryPath)
	key := ResolvePath(path)
	entry := doc.Overrides[key]
	if v, ok := patch["favorite"].(bool); ok {
		entry.Favorite = &v
	}
	if v, ok := patch["archived"].(bool); ok {
		entry.Archived = &v
	}
	if raw, ok := patch["tags"]; ok {
		// Supports either an array (replace) or add/remove semantics via addTags/removeTags.
		if list, ok := raw.([]any); ok {
			tags := make([]string, 0, len(list))
			for _, item := range list {
				if s, ok := item.(string); ok {
					tags = append(tags, s)
				}
			}
			entry.Tags = &tags
		}
	}
	if add, ok := patch["addTags"].([]any); ok {
		tags := []string{}
		if entry.Tags != nil {
			tags = append(tags, (*entry.Tags)...)
		}
		for _, item := range add {
			if s, ok := item.(string); ok {
				tags = append(tags, s)
			}
		}
		entry.Tags = &tags
	}
	if rm, ok := patch["removeTags"].([]any); ok {
		remove := map[string]bool{}
		for _, item := range rm {
			if s, ok := item.(string); ok {
				remove[s] = true
			}
		}
		if entry.Tags != nil {
			tags := make([]string, 0, len(*entry.Tags))
			for _, t := range *entry.Tags {
				if !remove[t] {
					tags = append(tags, t)
				}
			}
			entry.Tags = &tags
		}
	}
	doc.Overrides[key] = entry
	return WriteRegistry(registryPath, doc)
}

// WorkspaceEnumerationPaths returns every workspace occurrence path (canonical
// entry path plus reach path, including symlink shortcuts) that may hold pi
// session files. The second result is false when a configured root could not
// be accessed or the scan budget was exhausted; callers must skip destructive
// sweeps in that case, mirroring the reference boot GC guard.
func WorkspaceEnumerationPaths(roots []string, managerRoot string) ([]string, bool) {
	seen := map[string]bool{}
	paths := []string{}
	add := func(p string) {
		if p == "" || seen[p] {
			return
		}
		seen[p] = true
		paths = append(paths, p)
	}

	budget := 50000
	visits := 0
	exhausted := false
	mgr := ResolvePath(managerRoot)
	if resolved, err := filepath.EvalSymlinks(mgr); err == nil {
		mgr = resolved
	}

	seenRoots := map[string]bool{}
	for _, root := range roots {
		if root == "" {
			continue
		}
		abs := ResolvePath(root)
		if seenRoots[abs] {
			continue
		}
		seenRoots[abs] = true
		canonical, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return nil, false
		}
		info, err := os.Stat(canonical)
		if err != nil || !info.IsDir() {
			return nil, false
		}
		if _, err := os.ReadDir(canonical); err != nil {
			return nil, false
		}

		var walk func(reach, canon string, ancestors map[string]bool)
		walk = func(reach, canon string, ancestors map[string]bool) {
			if exhausted {
				return
			}
			if visits >= budget {
				exhausted = true
				return
			}
			visits++
			if managerRoot != "" && isWithin(canon, mgr) {
				return
			}
			entries, err := os.ReadDir(reach)
			if err != nil {
				return
			}
			recognized := false
			if data, err := os.ReadFile(filepath.Join(reach, "AGENTS.md")); err == nil {
				if parsePersonaMarker(string(data)) != nil {
					recognized = true
				}
			}
			if !recognized {
				for _, ent := range entries {
					if ent.Name() == ".git" {
						recognized = true
						break
					}
				}
			}
			if recognized {
				add(canon)
				add(reach)
				return
			}
			for _, ent := range entries {
				name := ent.Name()
				if PrunedBasenames[name] {
					continue
				}
				childReach := filepath.Join(reach, name)
				isDir := ent.IsDir()
				isSymlink := ent.Type()&os.ModeSymlink != 0
				if !isDir && !isSymlink {
					continue
				}
				childCanonical := filepath.Join(canon, name)
				if isSymlink {
					resolved, err := filepath.EvalSymlinks(childReach)
					if err != nil {
						continue
					}
					st, err := os.Stat(resolved)
					if err != nil || !st.IsDir() {
						continue
					}
					childCanonical = resolved
				} else {
					st, err := os.Stat(childReach)
					if err != nil || !st.IsDir() {
						continue
					}
				}
				if ancestors[childCanonical] {
					continue
				}
				next := make(map[string]bool, len(ancestors)+1)
				for k, v := range ancestors {
					next[k] = v
				}
				next[childCanonical] = true
				walk(childReach, childCanonical, next)
			}
		}
		walk(abs, canonical, map[string]bool{canonical: true})
		if exhausted {
			return nil, false
		}
	}

	add(managerRoot)
	add(ResolvePath(managerRoot))
	if resolved, err := filepath.EvalSymlinks(ResolvePath(managerRoot)); err == nil {
		add(resolved)
	}
	return paths, true
}
