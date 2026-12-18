package session

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"pimote/internal/jsonutil"
	"pimote/internal/protocol"
)

type costTotals struct {
	Input      float64
	Output     float64
	CacheRead  float64
	CacheWrite float64
}

func usageForEntry(entry Entry) map[string]any {
	switch jsonutil.Str(entry, "type") {
	case "message":
		msg, _ := jsonutil.Map(entry["message"])
		role := jsonutil.Str(msg, "role")
		if role == "assistant" || role == "toolResult" {
			u, _ := jsonutil.Map(msg["usage"])
			return u
		}
	case "compaction", "branch_summary", "usage":
		u, _ := jsonutil.Map(entry["usage"])
		return u
	}
	return nil
}

func addUsageCost(totals *costTotals, usage map[string]any) {
	if usage == nil {
		return
	}
	cost, ok := jsonutil.Map(usage["cost"])
	if !ok {
		return
	}
	if v, ok := jsonutil.IsFiniteNonNegative(cost["input"]); ok {
		totals.Input += v
	}
	if v, ok := jsonutil.IsFiniteNonNegative(cost["output"]); ok {
		totals.Output += v
	}
	if v, ok := jsonutil.IsFiniteNonNegative(cost["cacheRead"]); ok {
		totals.CacheRead += v
	}
	if v, ok := jsonutil.IsFiniteNonNegative(cost["cacheWrite"]); ok {
		totals.CacheWrite += v
	}
}

func accumulateSessionCost(entries []Entry) costTotals {
	var totals costTotals
	for _, entry := range entries {
		addUsageCost(&totals, usageForEntry(entry))
	}
	return totals
}

// recomputeMeta rebuilds the cached SessionMeta from disk entries and cached stats.
func (s *Slot) recomputeMeta() {
	idx, err := s.LoadIndex()
	var entries []Entry
	if err == nil && idx != nil {
		entries = idx.Entries
	}
	cost := accumulateSessionCost(entries)
	s.metaMu.RLock()
	stats := s.stats
	levels := s.levels
	_ = levels
	branch := s.gitBranch
	scope := s.gitScope
	s.metaMu.RUnlock()

	var contextUsage *protocol.ContextUsage
	if stats.ContextUsage != nil && (stats.ContextUsage.Tokens != nil || stats.ContextUsage.Percent != nil) {
		contextUsage = &protocol.ContextUsage{
			Percent:       stats.ContextUsage.Percent,
			ContextWindow: stats.ContextUsage.ContextWindow,
		}
	}
	tokens := map[string]any{
		"input":      stats.Tokens.Input,
		"output":     stats.Tokens.Output,
		"cacheRead":  stats.Tokens.CacheRead,
		"cacheWrite": stats.Tokens.CacheWrite,
		"total":      stats.Tokens.Total,
	}
	costMap := map[string]any{
		"input":      cost.Input,
		"output":     cost.Output,
		"cacheRead":  cost.CacheRead,
		"cacheWrite": cost.CacheWrite,
	}
	meta := protocol.SessionMeta{
		GitBranch:       branch,
		GitScope:        scope,
		ContextUsage:    contextUsage,
		LifetimeCostUsd: stats.Cost,
		UsageBreakdown: map[string]any{
			"tokens": tokens,
			"cost":   costMap,
		},
	}
	s.metaMu.Lock()
	s.meta = meta
	s.metaMu.Unlock()
}

// Meta returns the cached session metadata.
func (s *Slot) Meta() protocol.SessionMeta {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.meta
}

func gitEnv() []string {
	env := os.Environ()
	out := make([]string, 0, len(env)+2)
	for _, kv := range env {
		key := kv
		if i := strings.IndexByte(kv, '='); i >= 0 {
			key = kv[:i]
		}
		if key == "GIT_DIR" || key == "GIT_WORK_TREE" || key == "GIT_COMMON_DIR" ||
			key == "GIT_INDEX_FILE" || key == "GIT_OBJECT_DIRECTORY" ||
			key == "GIT_ALTERNATE_OBJECT_DIRECTORIES" || key == "GIT_NAMESPACE" ||
			key == "GIT_PREFIX" || key == "GIT_CEILING_DIRECTORIES" ||
			key == "GIT_DISCOVERY_ACROSS_FILESYSTEM" || key == "GIT_SHALLOW_FILE" ||
			key == "GIT_QUARANTINE_PATH" || key == "GIT_CONFIG" ||
			strings.HasPrefix(key, "GIT_CONFIG_KEY_") || strings.HasPrefix(key, "GIT_CONFIG_VALUE_") {
			continue
		}
		out = append(out, kv)
	}
	out = append(out, "GIT_OPTIONAL_LOCKS=0", "GIT_NO_LAZY_FETCH=1")
	return out
}

func runGit(cwd string, args ...string) (string, int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = cwd
	cmd.Env = gitEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			code = exit.ExitCode()
		} else {
			code = -1
		}
	}
	return strings.TrimSpace(stdout.String()), code, err
}

func getGitBranch(cwd string) *string {
	if out, _, err := runGit(cwd, "branch", "--show-current"); err == nil && out != "" {
		v := out
		return &v
	}
	if out, _, err := runGit(cwd, "rev-parse", "--abbrev-ref", "HEAD"); err == nil && out != "" && out != "HEAD" {
		v := out
		return &v
	}
	return nil
}

func getGitScope(cwd string) string {
	if _, code, err := runGit(cwd, "symbolic-ref", "-q", "HEAD"); err == nil {
		return "checkout"
	} else if code == 1 {
		if _, _, err2 := runGit(cwd, "rev-parse", "--verify", "HEAD"); err2 == nil {
			return "detached"
		}
		return "unavailable"
	}
	// Not a checkout at cwd. Look for immediate child checkouts (hub layout).
	entries, err := os.ReadDir(cwd)
	if err != nil {
		return "none"
	}
	for _, entry := range entries {
		if !entry.IsDir() || entry.Name() == "node_modules" || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		child := filepath.Join(cwd, entry.Name())
		if _, err := os.Stat(filepath.Join(child, ".git")); err == nil {
			return "hub"
		}
	}
	return "none"
}

// refreshGit recomputes git branch and scope for the slot workspace.
func (s *Slot) refreshGit() {
	cwd := s.WorkspacePath()
	branch := getGitBranch(cwd)
	scope := getGitScope(cwd)
	s.metaMu.Lock()
	changed := s.gitScope != scope || (s.gitBranch == nil) != (branch == nil) ||
		(s.gitBranch != nil && branch != nil && *s.gitBranch != *branch)
	s.gitBranch = branch
	s.gitScope = scope
	s.metaMu.Unlock()
	s.recomputeMeta()
	if changed {
		s.emitStateChanged()
	}
}

// pollGit refreshes git information for every live slot.
func (m *Manager) pollGit() {
	byWorkspace := map[string][]*Slot{}
	for _, slot := range m.All() {
		ws := slot.WorkspacePath()
		byWorkspace[ws] = append(byWorkspace[ws], slot)
	}
	for _, slots := range byWorkspace {
		if len(slots) == 0 {
			continue
		}
		ws := slots[0].WorkspacePath()
		branch := getGitBranch(ws)
		scope := getGitScope(ws)
		for _, slot := range slots {
			slot.metaMu.Lock()
			changed := slot.gitScope != scope || (slot.gitBranch == nil) != (branch == nil) ||
				(slot.gitBranch != nil && branch != nil && *slot.gitBranch != *branch)
			slot.gitBranch = branch
			slot.gitScope = scope
			slot.metaMu.Unlock()
			if changed {
				slot.recomputeMeta()
				slot.emitStateChanged()
			}
		}
	}
}

// StartGitPolling begins periodic git branch refreshes until Shutdown.
func (m *Manager) StartGitPolling(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(4 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.pollGit()
			}
		}
	}()
}
