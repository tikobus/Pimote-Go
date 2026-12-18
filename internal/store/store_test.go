package store

import (
	"os"
	"path/filepath"
	"testing"
)

func TestScanWorkspacesRepoAndPersona(t *testing.T) {
	root := t.TempDir()
	repo := filepath.Join(root, "repo")
	if err := os.MkdirAll(filepath.Join(repo, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	persona := filepath.Join(root, "persona")
	if err := os.MkdirAll(persona, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(persona, "AGENTS.md"), []byte("---\nkind: persona\nname: Helper\ndescription: test\n---\nbody\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	registry := filepath.Join(root, "state", "projects", "registry.json")
	workspaces := ScanWorkspaces([]string{root}, filepath.Join(root, "manager"), registry)
	if len(workspaces) != 2 {
		t.Fatalf("expected 2 workspaces, got %d: %+v", len(workspaces), workspaces)
	}
	byName := map[string]string{}
	for _, ws := range workspaces {
		byName[ws.Name] = ws.Nature
		if ws.Name == "persona" && (ws.Persona == nil || ws.Persona.Name != "Helper") {
			t.Fatalf("persona info missing: %+v", ws)
		}
	}
	if byName["repo"] != "code" || byName["persona"] != "persona" {
		t.Fatalf("classification mismatch: %v", byName)
	}
}

func TestSessionFileSummaryAndArchive(t *testing.T) {
	agentDir := t.TempDir()
	ws := "/tmp/proj"
	dir := SessionDirFor(agentDir, ws)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "2026-01-01T00-00-00-000Z_sess1.jsonl")
	content := "" +
		`{"type":"session","version":3,"id":"sess1","timestamp":"2026-01-01T00:00:00.000Z","cwd":"/tmp/proj"}` + "\n" +
		`{"type":"message","id":"e1","parentId":null,"timestamp":"2026-01-01T00:00:01.000Z","message":{"role":"user","content":[{"type":"text","text":"hello world"}]}}` + "\n" +
		`{"type":"session_info","id":"e2","parentId":"e1","timestamp":"2026-01-01T00:00:02.000Z","name":"My Session"}` + "\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	st := New(filepath.Join(agentDir, "sessions"), filepath.Join(agentDir, "metadata.json"))
	recs := st.ListRecords(ws)
	if len(recs) != 1 {
		t.Fatalf("expected 1 record, got %d", len(recs))
	}
	rec := recs[0]
	if rec.ID != "sess1" || rec.Name != "My Session" || rec.FirstMessage != "hello world" || rec.CWD != "/tmp/proj" {
		t.Fatalf("record mismatch: %+v", rec)
	}
	if st.IsArchived(path) {
		t.Fatalf("session should not be archived yet")
	}
	if err := st.SetArchived([]string{path}, true); err != nil {
		t.Fatal(err)
	}
	if !st.IsArchived(path) {
		t.Fatalf("session should be archived")
	}
	// Archive metadata should survive a fresh store instance.
	st2 := New(filepath.Join(agentDir, "sessions"), filepath.Join(agentDir, "metadata.json"))
	if !st2.IsArchived(path) {
		t.Fatalf("archive metadata not reloaded")
	}
	// AppendSessionInfo should update the session name.
	if err := AppendSessionInfo(path, "Renamed"); err != nil {
		t.Fatal(err)
	}
	st3 := New(filepath.Join(agentDir, "sessions"), filepath.Join(agentDir, "metadata.json"))
	recs = st3.ListRecords(ws)
	if len(recs) != 1 || recs[0].Name != "Renamed" {
		t.Fatalf("renamed session mismatch: %+v", recs)
	}
}
