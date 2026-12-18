package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadMissingReturnsDefaults(t *testing.T) {
	dir := t.TempDir()
	cfg, exists, err := Load(filepath.Join(dir, "missing.json"))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if exists {
		t.Fatalf("expected exists=false for missing file")
	}
	if cfg.Port == 0 {
		t.Fatalf("expected default port")
	}
	if cfg.Port != DefaultPort || cfg.AppName == "" {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestSaveAndLoadRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "config.json")
	cfg := Defaults()
	cfg.Port = 4321
	cfg.Host = "127.0.0.1"
	cfg.Roots = []string{"/tmp/a"}
	if err := Save(path, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, exists, err := Load(path)
	if err != nil || !exists {
		t.Fatalf("Load: exists=%v err=%v", exists, err)
	}
	if loaded.Port != 4321 || loaded.Host != "127.0.0.1" {
		t.Fatalf("unexpected roundtrip: %+v", loaded)
	}
	if len(loaded.Roots) != 1 || loaded.Roots[0] != "/tmp/a" {
		t.Fatalf("roots mismatch: %v", loaded.Roots)
	}
}

func TestApplyEnvOverridesPort(t *testing.T) {
	t.Setenv("PORT", "4999")
	cfg := Defaults()
	cfg.Normalize()
	cfg.ApplyEnvOverrides()
	if cfg.Port != 4999 {
		t.Fatalf("expected PORT override, got %d", cfg.Port)
	}
}

func TestExpandHome(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	if got := ExpandHome("~/projects"); got != filepath.Join(home, "projects") {
		t.Fatalf("ExpandHome got %q", got)
	}
	if got := ExpandHome("/abs/path"); got != "/abs/path" {
		t.Fatalf("absolute path changed: %q", got)
	}
}

func TestReadOnlyLoadDoesNotRewrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	raw := "{\n  \"port\": 3999,\n  \"unknownField\": {\"keep\": true}\n}\n"
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(path)
	if string(after) != raw {
		t.Fatalf("Load rewrote config file: %s", after)
	}
}
