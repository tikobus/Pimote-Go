package server

import (
	"encoding/json"
	"math"
	"path/filepath"
	"strings"

	"pimote/internal/protocol"
)

func strField(m map[string]any, key string) string {
	if v, ok := m[key].(string); ok {
		return v
	}
	return ""
}

func boolField(m map[string]any, key string) bool {
	if v, ok := m[key].(bool); ok {
		return v
	}
	return false
}

func numField(m map[string]any, key string) (float64, bool) {
	switch v := m[key].(type) {
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			return v, true
		}
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return f, true
		}
	}
	return 0, false
}

func intField(m map[string]any, key string, def int) int {
	if v, ok := numField(m, key); ok {
		return int(v)
	}
	return def
}

func strSlice(v any) []string {
	items, ok := v.([]any)
	if !ok {
		if ss, ok := v.([]string); ok {
			return ss
		}
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func parseTranscriptAttachment(raw any) *protocol.TranscriptAttachment {
	m, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	att := &protocol.TranscriptAttachment{}
	if initialRaw, ok := m["initial"]; ok && initialRaw != nil {
		if im, ok := initialRaw.(map[string]any); ok {
			q := protocol.TranscriptQuery{}
			if anchor, ok := im["anchor"].(map[string]any); ok {
				q.Anchor.Kind = strField(anchor, "kind")
				q.Anchor.EntryID = strField(anchor, "entryId")
				q.Anchor.Role = strField(anchor, "role")
			}
			q.LeafID = strField(im, "leafId")
			q.Count = intField(im, "count", 0)
			q.MaxBytes = intField(im, "maxBytes", 0)
			q.KnownEntryIDs = strSlice(im["knownEntryIds"])
			att.Initial = &q
		}
	}
	return att
}

func absPath(raw string) (string, bool) {
	if raw == "" || strings.ContainsRune(raw, '\x00') || !filepath.IsAbs(raw) {
		return "", false
	}
	return filepath.Clean(raw), true
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		if n != float64(int64(n)) {
			return 0, false
		}
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		if err != nil {
			return 0, false
		}
		return i, true
	case int:
		return int64(n), true
	case int64:
		return n, true
	}
	return 0, false
}
