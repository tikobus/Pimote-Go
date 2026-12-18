package session

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func testIndex() *Index {
	entries := []Entry{
		testMsg("u1", "", "user", "hello"),
		testMsg("a1", "u1", "assistant", "hi"),
		testMsg("a2", "a1", "assistant", "second"),
		{"type": "label", "id": "l1", "parentId": "a2", "timestamp": "2026-01-01T00:00:01.000Z", "targetId": "u1", "label": "first"},
		testMsg("u2", "l1", "user", "branch"),
		{"type": "label", "id": "l2", "parentId": "u2", "timestamp": "2026-01-01T00:00:02.000Z", "targetId": "u1", "label": ""},
		{"type": "label", "id": "l3", "parentId": "l2", "timestamp": "2026-01-01T00:00:03.000Z", "targetId": "u1", "label": "renamed"},
	}
	return NewIndex(entries, map[string]any{"type": "session", "version": float64(3), "id": "s1"})
}

func testMsg(id, parent, role, text string) Entry {
	e := Entry{
		"type":      "message",
		"id":        id,
		"timestamp": "2026-01-01T00:00:00.000Z",
		"message": map[string]any{
			"role":      role,
			"timestamp": float64(1767225600000),
			"content":   []any{map[string]any{"type": "text", "text": text}},
		},
	}
	if parent != "" {
		e["parentId"] = parent
	}
	return e
}

func TestIndexBranchAndLabels(t *testing.T) {
	idx := testIndex()
	if got := idx.Labels["u1"]; got.Label != "renamed" || got.Timestamp != "2026-01-01T00:00:03.000Z" {
		t.Fatalf("labels = %#v", idx.Labels)
	}
	path := idx.BranchPath("u2")
	var ids []string
	for _, e := range path {
		ids = append(ids, e["id"].(string))
	}
	if got := strings.Join(ids, ","); got != "u1,a1,a2,l1,u2" {
		t.Fatalf("path = %s", got)
	}
	if idx.LeafID != "l3" {
		t.Fatalf("leaf = %q", idx.LeafID)
	}
}

func TestNavigateTarget(t *testing.T) {
	idx := testIndex()
	leaf, text, err := idx.NavigateTarget("u2")
	if err != nil || leaf == nil || *leaf != "l1" || text == nil || *text != "branch" {
		t.Fatalf("navigate user: leaf=%v text=%v err=%v", leaf, text, err)
	}
	leaf, text, err = idx.NavigateTarget("a1")
	if err != nil || leaf == nil || *leaf != "a1" || text != nil {
		t.Fatalf("navigate assistant: leaf=%v text=%v err=%v", leaf, text, err)
	}
	if _, _, err := idx.NavigateTarget("missing"); err == nil || !strings.Contains(err.Error(), "Entry missing not found") {
		t.Fatalf("missing error = %v", err)
	}
}

func TestForkLeafMessages(t *testing.T) {
	idx := testIndex()
	leaf, err := idx.ForkLeaf("a2")
	if err != nil || leaf != "a2" {
		t.Fatalf("assistant fork leaf = %q err=%v", leaf, err)
	}
	leaf, err = idx.ForkLeaf("u2")
	if err != nil || leaf != "l1" {
		t.Fatalf("user fork leaf = %q err=%v", leaf, err)
	}
	leaf, err = idx.ForkLeaf("u1")
	if err != nil || leaf != "" {
		t.Fatalf("root user fork leaf = %q err=%v", leaf, err)
	}
}

func TestContextEntriesCompaction(t *testing.T) {
	entries := []Entry{
		testMsg("s", "", "system", "sys"),
		testMsg("u1", "s", "user", "one"),
		testMsg("a1", "u1", "assistant", "two"),
		{"type": "compaction", "id": "c1", "parentId": "a1", "timestamp": "2026-01-01T00:00:00.000Z", "summary": "sum", "firstKeptEntryId": "u1"},
		testMsg("u2", "c1", "user", "three"),
	}
	idx := NewIndex(entries, nil)
	ctx := idx.ContextEntries("u2")
	var ids []string
	for _, e := range ctx {
		ids = append(ids, e["id"].(string))
	}
	// System message before compaction is dropped, entries from firstKept onward retained.
	if got := strings.Join(ids, ","); got != "c1,u1,a1,u2" {
		t.Fatalf("context = %s", got)
	}
}

func TestBuildTree(t *testing.T) {
	idx := testIndex()
	tree := idx.BuildTree()
	if len(tree.Tree) != 1 || tree.Tree[0].ID != "u1" {
		t.Fatalf("tree = %#v", tree.Tree)
	}
	if tree.CurrentLeafID == nil || *tree.CurrentLeafID != "l3" {
		t.Fatalf("leaf = %v", tree.CurrentLeafID)
	}
	if len(tree.Tree[0].Children) != 1 || tree.Tree[0].Children[0].ID != "a1" {
		t.Fatalf("children = %#v", tree.Tree[0].Children)
	}
}

func TestCreateBranchedSession(t *testing.T) {
	idx := testIndex()
	dir := t.TempDir()
	file, id, err := idx.CreateBranchedSession("u2", dir, "/tmp/ws", "/tmp/parent.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(file, "_"+id+".jsonl") {
		t.Fatalf("file = %q id = %q", file, id)
	}
	if !strings.HasPrefix(filepath.Base(file), "2026-") && !strings.Contains(filepath.Base(file), "_") {
		t.Fatalf("unexpected file name %q", file)
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	header, entries, err := LoadSessionFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if header["parentSession"] != "/tmp/parent.jsonl" || header["id"] != id || header["cwd"] != "/tmp/ws" {
		t.Fatalf("header = %#v", header)
	}
	if len(lines) != 1+len(entries) {
		t.Fatalf("line count mismatch")
	}
	// Path excludes labels l1/l2/l3, relinks u2 under a2, carries label entry at end.
	byID := map[string]Entry{}
	for _, e := range entries {
		byID[e["id"].(string)] = e
	}
	if _, ok := byID["l1"]; ok {
		t.Fatalf("label entry from source path should not be copied: %#v", byID)
	}
	if byID["u2"]["parentId"] != "a2" {
		t.Fatalf("u2 parent = %v", byID["u2"]["parentId"])
	}
	var lastLabel Entry
	for _, e := range entries {
		if e["type"] == "label" {
			lastLabel = e
		}
	}
	if lastLabel == nil || lastLabel["targetId"] != "u1" || lastLabel["label"] != "renamed" {
		t.Fatalf("label = %#v", lastLabel)
	}
}
