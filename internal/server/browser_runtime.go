package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// browserCapabilityInfo mirrors server/src/browser/runtime.ts Capability.
type browserCapabilityInfo struct {
	Status  string `json:"status"`
	Version string `json:"version,omitempty"`
}

type browserCapabilityCache struct {
	until  time.Time
	result browserCapabilityInfo
}

var (
	browserCapMu    sync.Mutex
	browserCapCache *browserCapabilityCache
	browserNameRe   = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$`)
	semverRe        = regexp.MustCompile(`^[vV]?([0-9]+)\.([0-9]+)\.([0-9]+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$`)
)

func browserCapability(refresh bool) browserCapabilityInfo {
	browserCapMu.Lock()
	defer browserCapMu.Unlock()
	now := time.Now()
	if !refresh && browserCapCache != nil && now.Before(browserCapCache.until) {
		return browserCapCache.result
	}
	result := detectBrowserCapability()
	browserCapCache = &browserCapabilityCache{until: now.Add(15 * time.Second), result: result}
	return result
}

func (s *Server) handleInternalBrowserCapability(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	if !s.checkEventToken(r) {
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(browserCapability(false))
}

func detectBrowserCapability() browserCapabilityInfo {
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, "agent-browser", "--version")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
			return browserCapabilityInfo{Status: "missing"}
		}
		var execErr *exec.Error
		if errors.As(err, &execErr) && errors.Is(execErr.Err, exec.ErrNotFound) {
			return browserCapabilityInfo{Status: "missing"}
		}
		return browserCapabilityInfo{Status: "incompatible"}
	}
	out := strings.TrimSpace(stdout.String())
	out = regexp.MustCompile(`^agent-browser\s+`).ReplaceAllString(out, "")
	version, ok := parseSemver(out)
	if !ok {
		return browserCapabilityInfo{Status: "incompatible"}
	}
	if semverGTE(version, semver{nums: [3]int{0, 45, 0}}) {
		return browserCapabilityInfo{Status: "available", Version: normalizeSemver(out)}
	}
	return browserCapabilityInfo{Status: "incompatible", Version: normalizeSemver(out)}
}

type semver struct {
	nums [3]int
	pre  string
}

func parseSemver(s string) (semver, bool) {
	m := semverRe.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return semver{}, false
	}
	var v semver
	for i := 0; i < 3; i++ {
		n, err := strconv.Atoi(m[i+1])
		if err != nil {
			return semver{}, false
		}
		v.nums[i] = n
	}
	v.pre = m[4]
	return v, true
}

func normalizeSemver(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(strings.TrimPrefix(s, "v"), "V")
	return s
}

func semverGTE(a, b semver) bool {
	for i := 0; i < 3; i++ {
		if a.nums[i] != b.nums[i] {
			return a.nums[i] > b.nums[i]
		}
	}
	if a.pre == "" && b.pre == "" {
		return true
	}
	// A prerelease has lower precedence than the associated normal version.
	if a.pre == "" {
		return true
	}
	if b.pre == "" {
		return false
	}
	return comparePrerelease(a.pre, b.pre) >= 0
}

func comparePrerelease(a, b string) int {
	as := strings.Split(a, ".")
	bs := strings.Split(b, ".")
	for i := 0; i < len(as) && i < len(bs); i++ {
		ap, bp := as[i], bs[i]
		an, aerr := strconv.Atoi(ap)
		bn, berr := strconv.Atoi(bp)
		if aerr == nil && berr == nil {
			if an != bn {
				if an < bn {
					return -1
				}
				return 1
			}
			continue
		}
		if aerr == nil {
			return -1
		}
		if berr == nil {
			return 1
		}
		if ap != bp {
			if ap < bp {
				return -1
			}
			return 1
		}
	}
	if len(as) != len(bs) {
		if len(as) < len(bs) {
			return -1
		}
		return 1
	}
	return 0
}

func browserNamespace(sessionID string) string {
	sum := sha256.Sum256([]byte(sessionID))
	return "pi-" + hex.EncodeToString(sum[:])[:16]
}

func withBrowserEnv(base []string, namespace string) []string {
	if base == nil {
		base = os.Environ()
	}
	out := make([]string, 0, len(base)+1)
	for _, entry := range base {
		if strings.HasPrefix(entry, "AGENT_BROWSER_NAMESPACE=") {
			continue
		}
		out = append(out, entry)
	}
	out = append(out, "AGENT_BROWSER_NAMESPACE="+namespace)
	return out
}

func isBrowserName(value string) bool {
	return browserNameRe.MatchString(value)
}

func listBrowsers(namespace string) ([]string, error) {
	if browserCapability(false).Status != "available" {
		return []string{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, "agent-browser", "session", "list", "--json")
	cmd.Env = withBrowserEnv(os.Environ(), namespace)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &bytes.Buffer{}
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	var parsed any
	dec := json.NewDecoder(bytes.NewReader(stdout.Bytes()))
	dec.UseNumber()
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("Invalid agent-browser session list")
	}
	root, ok := parsed.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("Invalid agent-browser session list")
	}
	data, ok := root["data"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("Invalid agent-browser session list")
	}
	sessions, ok := data["sessions"].([]any)
	if !ok {
		return nil, fmt.Errorf("Invalid agent-browser session list")
	}
	out := make([]string, 0, len(sessions))
	for _, item := range sessions {
		if name, ok := item.(string); ok && isBrowserName(name) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out, nil
}
