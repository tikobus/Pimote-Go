package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const memoryStub = "# Memory\n\nDurable notes for this persona. Update this file as you learn.\n"

const memoryMaintenanceInstruction = "Keep your long-term notes up to date in memory.md: record decisions, durable context, and anything worth remembering there."

const managerAgentsTemplate = `---
kind: persona
name: manager
description: primary manager for this Pimote installation.
---

# Manager

## Vision

Keep this Pimote installation's workspaces, personas, hubs, and sessions clear and useful. Help the user understand the installation and coordinate work across its workspaces and agents.

## Memory

` + memoryMaintenanceInstruction + "\n"

func jsonQuote(s string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s)
	return strings.TrimSuffix(buf.String(), "\n")
}

func personaFrontMatter(name, description string) string {
	return strings.Join([]string{
		"---",
		"kind: persona",
		"name: " + jsonQuote(name),
		"description: " + jsonQuote(description),
		"---",
	}, "\n")
}

func bodySection(text string) string {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return ""
	}
	return "\n" + trimmed + "\n"
}

func personaAgentsMd(name, description, personaText string) string {
	return personaFrontMatter(name, description) + "\n" + bodySection(personaText)
}

func codeWorkspaceAgentsMd(name, body string) string {
	return "# " + name + "\n" + bodySection(body)
}

func seedFile(path, content string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil
		}
		return err
	}
	defer f.Close()
	_, err = f.WriteString(content)
	return err
}

func seedManagerRoot(managerRoot string) error {
	if managerRoot == "" {
		return nil
	}
	if err := os.MkdirAll(managerRoot, 0o755); err != nil {
		return err
	}
	if err := seedFile(filepath.Join(managerRoot, "AGENTS.md"), managerAgentsTemplate); err != nil {
		return err
	}
	return seedFile(filepath.Join(managerRoot, "memory.md"), memoryStub)
}

func seedPersonaWorkspace(root, name, description, personaText string) (string, error) {
	workspacePath := filepath.Join(root, name)
	created := false
	cleanup := func() {
		if created {
			_ = os.RemoveAll(workspacePath)
		}
	}
	if err := os.Mkdir(workspacePath, 0o755); err != nil {
		return "", err
	}
	created = true
	if err := os.WriteFile(filepath.Join(workspacePath, "AGENTS.md"), []byte(personaAgentsMd(name, description, personaText)), 0o644); err != nil {
		cleanup()
		return "", err
	}
	if err := os.WriteFile(filepath.Join(workspacePath, "memory.md"), []byte(memoryStub), 0o644); err != nil {
		cleanup()
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(workspacePath); err == nil {
		return resolved, nil
	}
	return workspacePath, nil
}

func seedCodeWorkspaceAgents(workspacePath, name, body string) error {
	return seedFile(filepath.Join(workspacePath, "AGENTS.md"), codeWorkspaceAgentsMd(name, body))
}

func createCodeWorkspace(root, name, body string) (string, error) {
	if !validWorkspaceName(name) {
		return "", errors.New("Invalid workspace name")
	}
	if root == "" {
		return "", errors.New("Invalid root")
	}
	if _, err := os.Stat(root); err != nil {
		return "", errors.New("Root does not exist")
	}
	target := filepath.Join(root, name)
	if _, err := os.Stat(target); err == nil {
		return "", errors.New("Directory already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := os.MkdirAll(target, 0o755); err != nil {
		return "", err
	}
	resolved := target
	if r, err := filepath.EvalSymlinks(target); err == nil {
		resolved = r
	}
	// Git init must run inside the target directory.
	cmd := exec.Command("git", "init")
	cmd.Dir = target
	if out, err := cmd.CombinedOutput(); err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return "", errors.New(msg)
	}
	if err := seedCodeWorkspaceAgents(resolved, name, body); err != nil {
		// Best effort per reference.
		_ = err
	}
	return resolved, nil
}
