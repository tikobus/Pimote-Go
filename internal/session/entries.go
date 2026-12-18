// Package session manages live pi RPC slots, on-disk session branches,
// transcript history, and the event buffer backing reconnect playback.
package session

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"pimote/internal/jsonutil"
	"pimote/internal/protocol"
)

// Entry is one decoded pi session JSONL entry.
type Entry = map[string]any

// LabelInfo is the most recent label attached to an entry.
type LabelInfo struct {
	Label     string
	Timestamp string
}

// Index is an in-memory tree index over session entries.
type Index struct {
	Entries  []Entry
	ByID     map[string]Entry
	Children map[string][]string
	Roots    []string
	LeafID   string
	Labels   map[string]LabelInfo
	Header   map[string]any
}

// Header is the session file header line.
type Header struct {
	Type          string `json:"type"`
	Version       int    `json:"version"`
	ID            string `json:"id"`
	Timestamp     string `json:"timestamp"`
	CWD           string `json:"cwd"`
	ParentSession string `json:"parentSession,omitempty"`
}

// LoadSessionFile decodes the header and entries of a pi session file.
func LoadSessionFile(path string) (map[string]any, []Entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 256*1024)
	var header map[string]any
	entries := make([]Entry, 0, 64)
	lineNo := 0
	for {
		line, err := br.ReadBytes('\n')
		trimmed := strings.TrimSpace(string(line))
		if trimmed != "" {
			lineNo++
			var obj map[string]any
			if jerr := json.Unmarshal([]byte(trimmed), &obj); jerr != nil {
				if lineNo == 1 {
					return nil, nil, fmt.Errorf("invalid session header: %w", jerr)
				}
			} else if obj != nil {
				if lineNo == 1 && jsonutil.Str(obj, "type") == "session" {
					header = obj
				} else if jsonutil.Str(obj, "type") == "session" {
					// ignore duplicate headers
				} else {
					entries = append(entries, obj)
				}
			}
		}
		if err != nil {
			break
		}
	}
	if header == nil {
		return nil, nil, errors.New("missing session header")
	}
	return header, entries, nil
}

// NewIndex builds a tree index from entries, mirroring pi SessionManager._buildIndex.
func NewIndex(entries []Entry, header map[string]any) *Index {
	idx := &Index{
		Entries:  entries,
		ByID:     make(map[string]Entry, len(entries)),
		Children: make(map[string][]string),
		Labels:   make(map[string]LabelInfo),
		Header:   header,
	}
	for _, e := range entries {
		id, _ := jsonutil.String(e, "id")
		if id == "" {
			continue
		}
		idx.ByID[id] = e
		idx.LeafID = id
		switch jsonutil.Str(e, "type") {
		case "label":
			target := jsonutil.Str(e, "targetId")
			if target == "" {
				continue
			}
			if label, ok := jsonutil.String(e, "label"); ok && label != "" {
				idx.Labels[target] = LabelInfo{Label: label, Timestamp: jsonutil.Str(e, "timestamp")}
			} else {
				delete(idx.Labels, target)
			}
		}
	}
	for _, e := range entries {
		id := jsonutil.Str(e, "id")
		if id == "" {
			continue
		}
		parentID, hasParent := jsonutil.String(e, "parentId")
		if !hasParent || parentID == "" || parentID == id {
			idx.Roots = append(idx.Roots, id)
			continue
		}
		if _, ok := idx.ByID[parentID]; ok {
			idx.Children[parentID] = append(idx.Children[parentID], id)
		} else {
			idx.Roots = append(idx.Roots, id)
		}
	}
	return idx
}

// LoadIndex reads a session file into an index.
func LoadIndex(path string) (*Index, error) {
	header, entries, err := LoadSessionFile(path)
	if err != nil {
		return nil, err
	}
	return NewIndex(entries, header), nil
}

// SetLeaf updates the active leaf pointer.
func (idx *Index) SetLeaf(id string) { idx.LeafID = id }

// BranchPath returns entries from root to leafID. An empty leafID uses the index leaf.
func (idx *Index) BranchPath(leafID string) []Entry {
	if leafID == "" {
		leafID = idx.LeafID
	}
	if leafID == "" {
		return nil
	}
	var path []Entry
	seen := map[string]bool{}
	cur := leafID
	for cur != "" && !seen[cur] {
		seen[cur] = true
		entry, ok := idx.ByID[cur]
		if !ok {
			break
		}
		path = append(path, entry)
		parent, has := jsonutil.String(entry, "parentId")
		if !has {
			break
		}
		cur = parent
	}
	for i, j := 0, len(path)-1; i < j; i, j = i+1, j-1 {
		path[i], path[j] = path[j], path[i]
	}
	return path
}

// ContextEntries mirrors pi's buildContextEntries: the context path honoring the
// latest compaction entry's firstKeptEntryId and dropping leading system messages
// before compaction.
func (idx *Index) ContextEntries(leafID string) []Entry {
	path := idx.BranchPath(leafID)
	if len(path) == 0 {
		return nil
	}
	compactionIdx := -1
	for i := len(path) - 1; i >= 0; i-- {
		if jsonutil.Str(path[i], "type") == "compaction" {
			compactionIdx = i
			break
		}
	}
	if compactionIdx == -1 {
		return path
	}
	compaction := path[compactionIdx]
	firstKept := jsonutil.Str(compaction, "firstKeptEntryId")
	out := make([]Entry, 0, len(path))
	out = append(out, compaction)
	found := false
	for i := 0; i < compactionIdx; i++ {
		e := path[i]
		if jsonutil.Str(e, "id") == firstKept {
			found = true
		}
		if !found {
			continue
		}
		if jsonutil.Str(e, "type") == "message" {
			if msg, ok := jsonutil.Map(e["message"]); ok && jsonutil.Str(msg, "role") == "system" {
				continue
			}
		}
		out = append(out, e)
	}
	out = append(out, path[compactionIdx+1:]...)
	return out
}

func textFromContent(content any, separator string) string {
	if s, ok := content.(string); ok {
		return s
	}
	blocks, ok := jsonutil.Slice(content)
	if !ok {
		return ""
	}
	texts := make([]string, 0, len(blocks))
	for _, raw := range blocks {
		block, ok := jsonutil.Map(raw)
		if !ok {
			continue
		}
		if jsonutil.Str(block, "type") == "text" {
			if t, ok := jsonutil.String(block, "text"); ok {
				texts = append(texts, t)
			}
		}
	}
	return strings.Join(texts, separator)
}

// ContentText joins text blocks from content without separator (pi contentText(..., "")).
func ContentText(content any) string {
	return textFromContent(content, "")
}

func conversationTextForEntry(entry Entry) (string, bool) {
	if jsonutil.Str(entry, "type") != "message" {
		return "", false
	}
	msg, ok := jsonutil.Map(entry["message"])
	if !ok {
		return "", false
	}
	role := jsonutil.Str(msg, "role")
	if role != "user" && role != "assistant" {
		return "", false
	}
	return textFromContent(msg["content"], "\n\n"), true
}

func previewForEntry(entry Entry) string {
	typ := jsonutil.Str(entry, "type")
	switch typ {
	case "message":
		msg, _ := jsonutil.Map(entry["message"])
		text := textFromContent(msg["content"], "\n")
		if text == "" {
			text = typ
		}
		return jsonutil.TrimPreview(text)
	case "custom_message":
		text := textFromContent(entry["content"], "\n")
		if text == "" {
			text = typ
		}
		return jsonutil.TrimPreview(text)
	case "compaction", "branch_summary":
		summary := jsonutil.Str(entry, "summary")
		if summary == "" {
			summary = typ
		}
		return jsonutil.TrimPreview(summary)
	case "context_edit":
		if v, ok := entry["replacement"]; ok && v == nil {
			return "prompt message omitted"
		}
		return "prompt message edited"
	default:
		return typ
	}
}

func treeNodeFor(idx *Index, id string) protocol.PimoteTreeNode {
	entry := idx.ByID[id]
	typ := jsonutil.Str(entry, "type")
	ts := jsonutil.Str(entry, "timestamp")
	if ts == "" {
		ts = "1970-01-01T00:00:00.000Z"
	}
	node := protocol.PimoteTreeNode{
		ID:        id,
		Type:      typ,
		Preview:   previewForEntry(entry),
		Timestamp: ts,
		Children:  []protocol.PimoteTreeNode{},
	}
	if typ == "message" {
		if msg, ok := jsonutil.Map(entry["message"]); ok {
			if role, ok := jsonutil.String(msg, "role"); ok {
				node.Role = &role
			}
		}
	} else if role, ok := jsonutil.String(entry, "role"); ok {
		node.Role = &role
	}
	if ct, ok := jsonutil.String(entry, "customType"); ok {
		node.CustomType = &ct
	}
	if conv, ok := conversationTextForEntry(entry); ok {
		node.ConversationText = &conv
	}
	if label, ok := idx.Labels[id]; ok {
		l := label.Label
		node.Label = &l
		if label.Timestamp != "" {
			lt := label.Timestamp
			node.LabelTimestamp = &lt
		}
	}
	for _, childID := range idx.Children[id] {
		node.Children = append(node.Children, treeNodeFor(idx, childID))
	}
	return node
}

// BuildTree maps the index into Pimote tree nodes plus the current leaf id.
func (idx *Index) BuildTree() protocol.GetTreeResponseData {
	tree := make([]protocol.PimoteTreeNode, 0, len(idx.Roots))
	for _, rootID := range idx.Roots {
		tree = append(tree, treeNodeFor(idx, rootID))
	}
	var leaf *string
	if idx.LeafID != "" {
		l := idx.LeafID
		leaf = &l
	}
	return protocol.GetTreeResponseData{Tree: tree, CurrentLeafID: leaf}
}

// NavigateTarget resolves pi's resolveTreeNavigationTarget for one entry.
// A user or custom message moves the leaf to its parent and returns its text.
func (idx *Index) NavigateTarget(targetID string) (newLeafID *string, editorText *string, err error) {
	entry, ok := idx.ByID[targetID]
	if !ok {
		return nil, nil, fmt.Errorf("Entry %s not found", targetID)
	}
	typ := jsonutil.Str(entry, "type")
	parentID, hasParent := jsonutil.String(entry, "parentId")
	var parent *string
	if hasParent && parentID != "" {
		p := parentID
		parent = &p
	}
	if typ == "message" {
		if msg, ok := jsonutil.Map(entry["message"]); ok && jsonutil.Str(msg, "role") == "user" {
			text := ContentText(msg["content"])
			return parent, &text, nil
		}
	}
	if typ == "custom_message" {
		text := ContentText(entry["content"])
		return parent, &text, nil
	}
	id := targetID
	return &id, nil, nil
}

// ForkLeaf resolves which branch leaf a fork on entryID should capture,
// mirroring Pimote's forkLeaf: non-assistant entries fork at their parent;
// assistant messages with unfinished tool calls walk forward to include the
// matching tool results.
func (idx *Index) ForkLeaf(entryID string) (string, error) {
	entry, ok := idx.ByID[entryID]
	if !ok {
		return "", fmt.Errorf("Entry %s not found", entryID)
	}
	typ := jsonutil.Str(entry, "type")
	if typ != "message" {
		parent, _ := jsonutil.String(entry, "parentId")
		return parent, nil
	}
	msg, _ := jsonutil.Map(entry["message"])
	role := jsonutil.Str(msg, "role")
	parent, _ := jsonutil.String(entry, "parentId")
	if role != "assistant" {
		return parent, nil
	}
	pending := map[string]bool{}
	blocks, _ := jsonutil.Slice(msg["content"])
	for _, raw := range blocks {
		if block, ok := jsonutil.Map(raw); ok && jsonutil.Str(block, "type") == "toolCall" {
			if id, ok := jsonutil.String(block, "id"); ok && id != "" {
				pending[id] = true
			}
		}
	}
	if len(pending) == 0 {
		return entryID, nil
	}
	branch := idx.BranchPath(idx.LeafID)
	start := -1
	for i, item := range branch {
		if jsonutil.Str(item, "id") == entryID {
			start = i
			break
		}
	}
	if start < 0 {
		return "", errors.New("Select a tool call on the current branch to fork.")
	}
	for i := start + 1; i < len(branch); i++ {
		next := branch[i]
		t := jsonutil.Str(next, "type")
		if t == "compaction" || t == "branch_summary" {
			break
		}
		if t != "message" {
			continue
		}
		m, _ := jsonutil.Map(next["message"])
		tcid := jsonutil.Str(m, "toolCallId")
		if jsonutil.Str(m, "role") != "toolResult" || !pending[tcid] {
			break
		}
		delete(pending, tcid)
		if len(pending) == 0 {
			return jsonutil.Str(next, "id"), nil
		}
	}
	return "", errors.New("Select a message with all its tool results before forking.")
}

func (idx *Index) nextChild(current Entry, pending map[string]bool, origin string) string {
	curID := jsonutil.Str(current, "id")
	// If the origin entry is on the path to the current leaf, follow the child
	// that leads toward the leaf first.
	preferred := map[string]bool{}
	if idx.LeafID != "" {
		path := idx.BranchPath(idx.LeafID)
		onPath := false
		for i, e := range path {
			if jsonutil.Str(e, "id") == origin {
				onPath = true
				_ = i
				break
			}
		}
		if onPath {
			for i := 0; i < len(path)-1; i++ {
				if jsonutil.Str(path[i], "id") == curID {
					preferred[jsonutil.Str(path[i+1], "id")] = true
					break
				}
			}
		}
	}
	for _, childID := range idx.Children[curID] {
		if preferred[childID] {
			return childID
		}
	}
	for _, childID := range idx.Children[curID] {
		child, ok := idx.ByID[childID]
		if !ok {
			continue
		}
		typ := jsonutil.Str(child, "type")
		if typ == "label" {
			continue
		}
		msg, _ := jsonutil.Map(child["message"])
		if typ == "message" && jsonutil.Str(msg, "role") == "toolResult" && pending[jsonutil.Str(msg, "toolCallId")] {
			return childID
		}
		if typ == "message" && jsonutil.Str(msg, "role") == "assistant" {
			return childID
		}
	}
	return ""
}

// CreateBranchedSession writes a new session file containing only the path from
// root to leafID, mirroring pi SessionManager.createBranchedSession.
func (idx *Index) CreateBranchedSession(leafID, sessionDir, cwd, previousFile string) (string, string, error) {
	path := idx.BranchPath(leafID)
	if len(path) == 0 {
		return "", "", fmt.Errorf("Entry %s not found", leafID)
	}
	type labelWrite struct {
		entry   Entry
		target  string
		label   string
		created string
	}
	pathWithoutLabels := make([]Entry, 0, len(path))
	replacementByLabelID := map[string]string{}
	var pendingLabelIDs []string
	var pathParentID any = nil
	var lastNonLabelID string
	for _, e := range path {
		if jsonutil.Str(e, "type") == "label" {
			pendingLabelIDs = append(pendingLabelIDs, jsonutil.Str(e, "id"))
			continue
		}
		eid := jsonutil.Str(e, "id")
		for _, lid := range pendingLabelIDs {
			replacementByLabelID[lid] = eid
		}
		pendingLabelIDs = nil
		clone := jsonutil.DeepCopy(e).(map[string]any)
		clone["parentId"] = pathParentID
		if jsonutil.Str(e, "type") == "compaction" {
			fk := jsonutil.Str(e, "firstKeptEntryId")
			if fk == eid {
				clone["firstKeptEntryId"] = eid
			} else if rep, ok := replacementByLabelID[fk]; ok {
				clone["firstKeptEntryId"] = rep
			}
		}
		pathWithoutLabels = append(pathWithoutLabels, clone)
		pathParentID = eid
		lastNonLabelID = eid
	}
	newID := NewSessionID()
	now := time.Now().UTC()
	timestamp := now.Format("2006-01-02T15:04:05.000Z")
	fileTimestamp := strings.NewReplacer(":", "-", ".", "-").Replace(timestamp)
	newFile := filepath.Join(sessionDir, fileTimestamp+"_"+newID+".jsonl")
	header := Header{
		Type:          "session",
		Version:       3,
		ID:            newID,
		Timestamp:     timestamp,
		CWD:           cwd,
		ParentSession: previousFile,
	}
	pathIDs := map[string]bool{}
	for _, e := range pathWithoutLabels {
		pathIDs[jsonutil.Str(e, "id")] = true
	}
	var labelsToWrite []LabelInfo
	var targets []string
	for target, info := range idx.Labels {
		if pathIDs[target] {
			targets = append(targets, target)
			labelsToWrite = append(labelsToWrite, info)
		}
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i] < targets[j] })
	var parent any = nil
	if lastNonLabelID != "" {
		parent = lastNonLabelID
	}
	lines := make([]Entry, 0, len(pathWithoutLabels)+len(targets))
	usedIDs := map[string]bool{}
	for _, e := range pathWithoutLabels {
		usedIDs[jsonutil.Str(e, "id")] = true
		lines = append(lines, e)
	}
	for i, target := range targets {
		lid := GenerateEntryID(usedIDs)
		usedIDs[lid] = true
		info := labelsToWrite[i]
		labelEntry := Entry{
			"type":      "label",
			"id":        lid,
			"parentId":  parent,
			"timestamp": info.Timestamp,
			"targetId":  target,
			"label":     info.Label,
		}
		lines = append(lines, labelEntry)
		parent = lid
	}
	if err := os.MkdirAll(sessionDir, 0o755); err != nil {
		return "", "", err
	}
	if err := writeSessionFile(newFile, header, lines); err != nil {
		return "", "", err
	}
	return newFile, newID, nil
}

// CreateFreshSession writes a new empty session file carrying parentSession,
// used when forking before the first saved entry.
func CreateFreshSession(sessionDir, cwd, previousFile string) (string, string, error) {
	newID := NewSessionID()
	now := time.Now().UTC()
	timestamp := now.Format("2006-01-02T15:04:05.000Z")
	fileTimestamp := strings.NewReplacer(":", "-", ".", "-").Replace(timestamp)
	newFile := filepath.Join(sessionDir, fileTimestamp+"_"+newID+".jsonl")
	header := Header{
		Type:          "session",
		Version:       3,
		ID:            newID,
		Timestamp:     timestamp,
		CWD:           cwd,
		ParentSession: previousFile,
	}
	if err := os.MkdirAll(sessionDir, 0o755); err != nil {
		return "", "", err
	}
	if err := writeSessionFile(newFile, header, nil); err != nil {
		return "", "", err
	}
	return newFile, newID, nil
}

func writeSessionFile(path string, header Header, entries []Entry) error {
	var b strings.Builder
	hb, err := json.Marshal(header)
	if err != nil {
		return err
	}
	b.Write(hb)
	b.WriteByte('\n')
	for _, e := range entries {
		eb, err := json.Marshal(e)
		if err != nil {
			return err
		}
		b.Write(eb)
		b.WriteByte('\n')
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(b.String()), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// NewSessionID returns a UUIDv7 formatted identifier.
func NewSessionID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	ms := uint64(time.Now().UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	b[6] = (b[6] & 0x0f) | 0x70
	b[8] = (b[8] & 0x3f) | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// GenerateEntryID returns a short 8-hex-char entry id not present in used.
func GenerateEntryID(used map[string]bool) string {
	for {
		var b [4]byte
		_, _ = rand.Read(b[:])
		id := hex.EncodeToString(b[:])
		if !used[id] {
			return id
		}
	}
}

// AppendEntries appends entries to an existing session JSONL file.
func AppendEntries(path string, entries []Entry) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	var b strings.Builder
	for _, e := range entries {
		eb, err := json.Marshal(e)
		if err != nil {
			return err
		}
		b.Write(eb)
		b.WriteByte('\n')
	}
	_, err = f.WriteString(b.String())
	return err
}

// NowISO returns an ISO timestamp with millisecond precision.
func NowISO() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}
