package transcript

import (
	"encoding/json"
	"strings"
	"testing"

	"pimote/internal/mapping"
	"pimote/internal/protocol"
)

func sptr(v string) *string { return &v }

func sampleEntries() ([]map[string]any, *string) {
	entries := []map[string]any{
		{"type": "model_change", "id": "e1", "parentId": nil, "provider": "p", "modelId": "m"},
		{"type": "message", "id": "e2", "parentId": "e1", "message": map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "hello"}}}},
		{"type": "message", "id": "e3", "parentId": "e2", "message": map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "world"}}}},
		{"type": "message", "id": "e4", "parentId": "e3", "message": map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "again"}}}},
	}
	return entries, sptr("e4")
}

func TestValidateQueryRules(t *testing.T) {
	valid := []protocol.TranscriptQuery{
		{Anchor: protocol.TranscriptAnchor{Kind: "tail"}, Count: 10},
		{Anchor: protocol.TranscriptAnchor{Kind: "before", EntryID: "abc"}, Count: 5},
		{Anchor: protocol.TranscriptAnchor{Kind: "previous", Role: "user"}, Count: 1},
	}
	for _, q := range valid {
		if err := ValidateQuery(&q); err != nil {
			t.Fatalf("expected valid query %+v: %v", q, err)
		}
	}
	invalid := []protocol.TranscriptQuery{
		{Anchor: protocol.TranscriptAnchor{Kind: "tail"}, Count: 0},
		{Anchor: protocol.TranscriptAnchor{Kind: "tail"}, Count: 201},
		{Anchor: protocol.TranscriptAnchor{Kind: "before"}, Count: 1},
		{Anchor: protocol.TranscriptAnchor{Kind: "nope"}, Count: 1},
		{Anchor: protocol.TranscriptAnchor{Kind: "tail"}, Count: 1, MaxBytes: -1},
	}
	for _, q := range invalid {
		if err := ValidateQuery(&q); err == nil {
			t.Fatalf("expected invalid query %+v", q)
		}
	}
}

func TestWindowTailAndPaging(t *testing.T) {
	entries, leaf := sampleEntries()
	h := New(entries, leaf, mapping.New(nil), nil)
	win, err := h.Window(protocol.TranscriptQuery{Anchor: protocol.TranscriptAnchor{Kind: "tail"}, Count: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(win.Entries) == 0 {
		t.Fatalf("expected entries")
	}
	if !win.HasOlder {
		t.Fatalf("expected older entries available")
	}
	if win.LastID == "" {
		t.Fatalf("expected last id")
	}
	// Previous user anchor returns window without newer than leaf.
	win2, err := h.Window(protocol.TranscriptQuery{Anchor: protocol.TranscriptAnchor{Kind: "previous", Role: "user"}, Count: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(win2.Entries) == 0 {
		t.Fatalf("expected previous user window")
	}
	raw, _ := json.Marshal(win2)
	if strings.Contains(string(raw), `"role":"user"`) == false && strings.Contains(string(raw), "user") == false {
		t.Fatalf("expected user message in window: %s", raw)
	}
}

func TestContentAndActionTarget(t *testing.T) {
	entries, leaf := sampleEntries()
	h := New(entries, leaf, mapping.New(nil), nil)
	win, err := h.Content([]string{"e2", "e3"}, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(win.Entries) != 2 {
		t.Fatalf("expected 2 content entries, got %d", len(win.Entries))
	}
	if got := h.ActionTarget("e3"); got != "e3" {
		t.Fatalf("expected action target e3, got %q", got)
	}
}

func TestLightMessageClipsLongText(t *testing.T) {
	long := strings.Repeat("a", 5000)
	msg := protocol.AgentMessage{Role: "assistant", Content: []protocol.MessageContent{{Type: "thinking", Text: long}}}
	light := LightMessage(msg)
	if len(light.Content) != 1 {
		t.Fatalf("unexpected content length")
	}
	if len(light.Content[0].Text) >= len(long) {
		t.Fatalf("expected clipped text, got %d chars", len(light.Content[0].Text))
	}
	if light.Deferred != true {
		t.Fatalf("expected deferred flag for clipped message")
	}
}
