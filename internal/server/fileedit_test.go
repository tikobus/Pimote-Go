package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEditableFileRoundTripAndSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "real.md")
	if err := os.WriteFile(target, []byte("old"), 0o640); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.md")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	data, err := writeEditableFile(link, "new content")
	if err != nil {
		t.Fatal(err)
	}
	if data["path"] != link {
		t.Fatalf("expected resolved requested path, got %v", data["path"])
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "new content" {
		t.Fatalf("write did not follow symlink: %q", got)
	}
	info, _ := os.Lstat(link)
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink was replaced")
	}
	loaded, err := readEditableFile(link)
	if err != nil {
		t.Fatal(err)
	}
	if loaded["exists"] != true || loaded["content"] != "new content" {
		t.Fatalf("read mismatch: %+v", loaded)
	}
}

func TestReadMissingAndBinaryRejected(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.txt")
	data, err := readEditableFile(missing)
	if err != nil || data["exists"] != false || data["content"] != "" {
		t.Fatalf("missing file mismatch: %+v err=%v", data, err)
	}
	bin := filepath.Join(dir, "bin.dat")
	if err := os.WriteFile(bin, []byte{1, 0, 2}, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readEditableFile(bin); err == nil || !strings.Contains(err.Error(), "binary") {
		t.Fatalf("expected binary rejection, got %v", err)
	}
}

func TestListInstructionVariants(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"AGENTS.md", "AGENTS.other.md", "AGENTS.persona.md"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	data, err := listInstructionVariants(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := data["names"].([]string)
	if len(names) != 2 || names[0] != "AGENTS.other.md" || names[1] != "AGENTS.persona.md" {
		t.Fatalf("unexpected variants: %v", names)
	}
}
