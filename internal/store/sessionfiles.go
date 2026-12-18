// Package store handles on-disk session records, archive metadata, and
// workspace discovery.
package store

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Record is a scanned pi session file summary.
type Record struct {
	ID               string
	Path             string
	CWD              string
	Name             string
	Created          time.Time
	Modified         time.Time
	MessageCount     int
	FirstMessage     string
	HasFirstMessage  bool
	LastActivity     time.Time
	ParentSession    string
	EndedWithNewline bool
}

// MetadataEntry is the archive state for one session file.
type MetadataEntry struct {
	Archived   bool   `json:"archived,omitempty"`
	ArchivedAt string `json:"archivedAt,omitempty"`
}

type metadataFile struct {
	Version  int                      `json:"version"`
	Sessions map[string]MetadataEntry `json:"sessions"`
}

type cacheEntry struct {
	size    int64
	modTime time.Time
	record  *Record // nil when the file is not a session file
}

// Store owns session record scanning and archive metadata.
type Store struct {
	SessionsDir  string
	MetadataPath string

	mu       sync.Mutex
	cache    map[string]*cacheEntry
	metadata map[string]MetadataEntry
	loaded   bool
}

// New creates a session store.
func New(sessionsDir, metadataPath string) *Store {
	return &Store{
		SessionsDir:  sessionsDir,
		MetadataPath: metadataPath,
		cache:        make(map[string]*cacheEntry),
	}
}

// SessionDirFor encodes a working directory exactly like pi's session storage.
func SessionDirFor(agentDir, cwd string) string {
	resolved := cwd
	if abs, err := filepath.Abs(cwd); err == nil {
		resolved = abs
	}
	safe := "--" + strings.NewReplacer("/", "-", "\\", "-", ":", "-").Replace(strings.TrimLeft(resolved, "/\\")) + "--"
	return filepath.Join(agentDir, "sessions", safe)
}

func (s *Store) sessionDirsFor(workspacePath string) []string {
	// SessionsDir is <agentDir>/sessions, so the parent is the agent dir.
	agentDir := filepath.Dir(s.SessionsDir)
	seen := map[string]bool{}
	var out []string
	add := func(p string) {
		dir := SessionDirFor(agentDir, p)
		if !seen[dir] {
			seen[dir] = true
			out = append(out, dir)
		}
	}
	add(workspacePath)
	if real, err := filepath.EvalSymlinks(workspacePath); err == nil && real != workspacePath {
		add(real)
	}
	// Also include a cleaned absolute path.
	if abs, err := filepath.Abs(workspacePath); err == nil && abs != workspacePath {
		add(abs)
	}
	return out
}

// ResolvePath returns the absolute cleaned path.
func ResolvePath(p string) string {
	if abs, err := filepath.Abs(p); err == nil {
		return filepath.Clean(abs)
	}
	return filepath.Clean(p)
}

// ListRecords returns session summaries for one workspace, newest activity first.
func (s *Store) ListRecords(workspacePath string) []Record {
	paths := map[string]bool{}
	for _, dir := range s.sessionDirsFor(workspacePath) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".jsonl") {
				continue
			}
			paths[filepath.Join(dir, ent.Name())] = true
		}
	}
	records := make([]Record, 0, len(paths))
	for path := range paths {
		if rec := s.summarizeCached(path); rec != nil {
			records = append(records, *rec)
		}
	}
	sort.Slice(records, func(i, j int) bool {
		if !records[i].Modified.Equal(records[j].Modified) {
			return records[i].Modified.After(records[j].Modified)
		}
		return records[i].ID > records[j].ID
	})
	// Deduplicate by session id, keeping the newest.
	seen := map[string]bool{}
	out := records[:0]
	for _, rec := range records {
		if seen[rec.ID] {
			continue
		}
		seen[rec.ID] = true
		out = append(out, rec)
	}
	return out
}

// ListAllRecords scans every session directory under SessionsDir.
func (s *Store) ListAllRecords() []Record {
	dirs, err := os.ReadDir(s.SessionsDir)
	if err != nil {
		return []Record{}
	}
	seenPath := map[string]bool{}
	seenID := map[string]bool{}
	var out []Record
	for _, d := range dirs {
		if !d.IsDir() {
			continue
		}
		entries, err := os.ReadDir(filepath.Join(s.SessionsDir, d.Name()))
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".jsonl") {
				continue
			}
			path := filepath.Join(s.SessionsDir, d.Name(), ent.Name())
			if seenPath[path] {
				continue
			}
			seenPath[path] = true
			rec := s.summarizeCached(path)
			if rec == nil || seenID[rec.ID] {
				continue
			}
			seenID[rec.ID] = true
			out = append(out, *rec)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Modified.After(out[j].Modified)
	})
	return out
}

// FindRecord locates a session by id, optionally constrained to a workspace.
func (s *Store) FindRecord(sessionID, workspacePath string) *Record {
	var records []Record
	if workspacePath != "" {
		records = s.ListRecords(workspacePath)
	} else {
		records = s.ListAllRecords()
	}
	for i := range records {
		if records[i].ID == sessionID {
			rec := records[i]
			return &rec
		}
	}
	return nil
}

// RecordForPath returns the cached/live summary for an exact file path.
func (s *Store) RecordForPath(path string) *Record {
	return s.summarizeCached(path)
}

// Invalidate drops the cached summary for a path.
func (s *Store) Invalidate(path string) {
	s.mu.Lock()
	delete(s.cache, path)
	s.mu.Unlock()
}

func (s *Store) summarizeCached(path string) *Record {
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		s.mu.Lock()
		delete(s.cache, path)
		s.mu.Unlock()
		return nil
	}
	s.mu.Lock()
	if ce, ok := s.cache[path]; ok && ce.size == info.Size() && ce.modTime.Equal(info.ModTime()) {
		rec := ce.record
		s.mu.Unlock()
		if rec == nil {
			return nil
		}
		copyRec := *rec
		return &copyRec
	}
	s.mu.Unlock()

	rec, err := summarizeFile(path, info)
	if err != nil {
		return nil
	}
	s.mu.Lock()
	s.cache[path] = &cacheEntry{size: info.Size(), modTime: info.ModTime(), record: rec}
	s.mu.Unlock()
	if rec == nil {
		return nil
	}
	copyRec := *rec
	return &copyRec
}

type sessionLine struct {
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	ParentID  *string         `json:"parentId"`
	Timestamp json.RawMessage `json:"timestamp"`
	CWD       string          `json:"cwd"`
	Name      *string         `json:"name"`
	Message   json.RawMessage `json:"message"`
}

type messageHead struct {
	Role      string          `json:"role"`
	Content   json.RawMessage `json:"content"`
	Timestamp float64         `json:"timestamp"`
}

func parseJSONTime(raw json.RawMessage) (time.Time, bool) {
	if len(raw) == 0 {
		return time.Time{}, false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
			if t, err := time.Parse(layout, s); err == nil {
				return t, true
			}
		}
	}
	var n float64
	if err := json.Unmarshal(raw, &n); err == nil {
		return timeFromMillis(n), true
	}
	return time.Time{}, false
}

func timeFromMillis(n float64) time.Time {
	sec := int64(n) / 1000
	nsec := (int64(n) % 1000) * int64(time.Millisecond)
	return time.Unix(sec, nsec)
}

func extractTextContent(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &blocks); err == nil {
		parts := make([]string, 0, len(blocks))
		for _, b := range blocks {
			if b.Type == "text" {
				parts = append(parts, b.Text)
			}
		}
		return strings.Join(parts, " ")
	}
	return ""
}

func summarizeFile(path string, info os.FileInfo) (*Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, 128*1024)
	var (
		header        *sessionLine
		name          string
		messageCount  int
		firstMessage  string
		lastActivity  time.Time
		firstParse    = true
		endedNewline  bool
	)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			endedNewline = line[len(line)-1] == '\n'
			trimmed := bytes.TrimSpace(bytes.TrimRight(line, "\r\n"))
			if len(trimmed) > 0 {
				var entry sessionLine
				if jerr := json.Unmarshal(trimmed, &entry); jerr == nil {
					if firstParse {
						firstParse = false
						if entry.Type != "session" || entry.ID == "" {
							return nil, nil
						}
						header = &entry
					} else {
						if entry.Type == "session_info" {
							if entry.Name != nil {
								name = strings.TrimSpace(*entry.Name)
							} else {
								name = ""
							}
						}
						if entry.Type == "message" {
							messageCount++
							var msg messageHead
							if json.Unmarshal(entry.Message, &msg) == nil {
								if msg.Role == "user" || msg.Role == "assistant" {
									var activity time.Time
									if msg.Timestamp > 0 {
										activity = timeFromMillis(msg.Timestamp)
									} else if t, ok := parseJSONTime(entry.Timestamp); ok {
										activity = t
									}
									if !activity.IsZero() && activity.After(lastActivity) {
										lastActivity = activity
									}
									if firstMessage == "" && msg.Role == "user" {
										firstMessage = extractTextContent(msg.Content)
									}
								}
							}
						}
					}
				}
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return nil, err
			}
			break
		}
	}
	if header == nil {
		return nil, nil
	}
	created, ok := parseJSONTime(header.Timestamp)
	if !ok {
		created = info.ModTime()
	}
	modified := created
	if !lastActivity.IsZero() && lastActivity.After(created) {
		modified = lastActivity
	}
	rec := &Record{
		ID:               header.ID,
		Path:             path,
		CWD:              header.CWD,
		Name:             name,
		Created:          created,
		Modified:         modified,
		MessageCount:     messageCount,
		FirstMessage:     firstMessage,
		HasFirstMessage:  firstMessage != "",
		LastActivity:     lastActivity,
		EndedWithNewline: endedNewline,
	}
	return rec, nil
}

// --- Archive metadata ---

func (s *Store) ensureMetadataLocked() {
	if s.loaded {
		return
	}
	s.loaded = true
	s.metadata = map[string]MetadataEntry{}
	data, err := os.ReadFile(s.MetadataPath)
	if err != nil {
		return
	}
	var mf metadataFile
	if err := json.Unmarshal(data, &mf); err != nil {
		return
	}
	for path, entry := range mf.Sessions {
		s.metadata[ResolvePath(path)] = entry
	}
}

func (s *Store) saveMetadataLocked() error {
	mf := metadataFile{Version: 1, Sessions: map[string]MetadataEntry{}}
	for path, entry := range s.metadata {
		if entry.Archived || entry.ArchivedAt != "" {
			mf.Sessions[path] = entry
		}
	}
	data, err := json.MarshalIndent(mf, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(s.MetadataPath), 0o755); err != nil {
		return err
	}
	tmp := s.MetadataPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.MetadataPath)
}

// IsArchived reports whether a session file is archived.
func (s *Store) IsArchived(path string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureMetadataLocked()
	return s.metadata[ResolvePath(path)].Archived
}

// SetArchived updates the archive flag for the given session files.
func (s *Store) SetArchived(paths []string, archived bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureMetadataLocked()
	now := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	for _, p := range paths {
		key := ResolvePath(p)
		if archived {
			entry := s.metadata[key]
			entry.Archived = true
			if entry.ArchivedAt == "" {
				entry.ArchivedAt = now
			}
			s.metadata[key] = entry
		} else {
			delete(s.metadata, key)
		}
	}
	return s.saveMetadataLocked()
}

// DeleteMetadata removes archive metadata for a session file.
func (s *Store) DeleteMetadata(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureMetadataLocked()
	if _, ok := s.metadata[ResolvePath(path)]; !ok {
		return nil
	}
	delete(s.metadata, ResolvePath(path))
	return s.saveMetadataLocked()
}

// --- Rename / delete ---

const isoTimestampLayout = "2006-01-02T15:04:05.000Z"

func randomEntryID() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%08x", time.Now().UnixNano()&0xffffffff)
	}
	return hex.EncodeToString(b[:])
}

// lastEntryID reads the tail of a session file and returns the last entry id.
func lastEntryID(f *os.File, size int64) *string {
	const window = 128 * 1024
	start := int64(0)
	if size > window {
		start = size - window
	}
	buf := make([]byte, size-start)
	n, _ := f.ReadAt(buf, start)
	buf = buf[:n]
	lines := bytes.Split(buf, []byte("\n"))
	from := 0
	if start > 0 {
		from = 1
	}
	for i := len(lines) - 1; i >= from; i-- {
		trimmed := bytes.TrimSpace(lines[i])
		if len(trimmed) == 0 {
			continue
		}
		var entry struct {
			Type string  `json:"type"`
			ID   string  `json:"id"`
			ParentID *string `json:"parentId"`
		}
		if json.Unmarshal(trimmed, &entry) != nil {
			continue
		}
		if entry.Type == "session" {
			return nil
		}
		if entry.ID != "" {
			id := entry.ID
			return &id
		}
		return nil
	}
	return nil
}

// AppendSessionInfo appends a pi-compatible session_info entry to a session file.
func AppendSessionInfo(path, name string) error {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	parentID := lastEntryID(f, info.Size())
	id := randomEntryID()
	if parentID != nil && *parentID == id {
		id = randomEntryID()
	}
	sanitized := strings.TrimSpace(strings.NewReplacer("\r", " ", "\n", " ").Replace(name))
	entry := map[string]any{
		"type":      "session_info",
		"id":        id,
		"parentId":  parentID,
		"timestamp": time.Now().UTC().Format(isoTimestampLayout),
		"name":      sanitized,
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	prefix := ""
	if info.Size() > 0 {
		// Check whether the file ends with a newline.
		var last [1]byte
		if _, err := f.ReadAt(last[:], info.Size()-1); err == nil && last[0] != '\n' {
			prefix = "\n"
		}
	}
	_, err = f.WriteString(prefix + string(data) + "\n")
	return err
}

// DeleteRecordFile removes a session file from disk.
func (s *Store) DeleteRecordFile(path string) error {
	err := os.Remove(path)
	s.Invalidate(path)
	_ = s.DeleteMetadata(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
