package tree

import (
	"encoding/json"
	"testing"
)

func TestParseRPC(t *testing.T) {
	raw := map[string]any{
		"leafId": "a2",
		"tree": []any{
			map[string]any{
				"entry": map[string]any{
					"id": "a1", "type": "message", "timestamp": "2026-01-01T00:00:00.000Z",
					"message": map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "hello"}}},
				},
				"children": []any{
					map[string]any{
						"entry": map[string]any{
							"id": "a2", "type": "message", "timestamp": "2026-01-01T00:00:01.000Z",
							"message": map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "hi"}}},
						},
						"children": []any{},
					},
				},
			},
		},
	}
	data, _ := json.Marshal(raw)
	got, err := ParseRPC(data)
	if err != nil {
		t.Fatal(err)
	}
	if got.CurrentLeafID == nil || *got.CurrentLeafID != "a2" {
		t.Fatalf("leaf mismatch: %+v", got.CurrentLeafID)
	}
	if len(got.Tree) != 1 || got.Tree[0].ID != "a1" || len(got.Tree[0].Children) != 1 {
		t.Fatalf("tree mismatch: %+v", got.Tree)
	}
}
