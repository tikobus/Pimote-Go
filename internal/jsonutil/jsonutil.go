// Package jsonutil provides small helpers for working with decoded JSON records.
package jsonutil

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"
)

// Map returns v as a JSON object.
func Map(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok
}

// Slice returns v as a JSON array.
func Slice(v any) ([]any, bool) {
	s, ok := v.([]any)
	return s, ok
}

// Str returns a string value when present.
func Str(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

// String returns a string value and whether it is a string.
func String(m map[string]any, key string) (string, bool) {
	if m == nil {
		return "", false
	}
	s, ok := m[key].(string)
	return s, ok
}

// Bool returns a boolean field with fallback.
func Bool(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	b, _ := m[key].(bool)
	return b
}

// BoolPtr returns a pointer when the field is a boolean.
func BoolPtr(m map[string]any, key string) *bool {
	if m == nil {
		return nil
	}
	b, ok := m[key].(bool)
	if !ok {
		return nil
	}
	return &b
}

// Number converts a JSON number to float64.
func Number(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(n, 64)
		return f, err == nil
	}
	return 0, false
}

// Num returns a numeric field with fallback.
func Num(m map[string]any, key string, fallback float64) float64 {
	if m == nil {
		return fallback
	}
	if n, ok := Number(m[key]); ok {
		return n
	}
	return fallback
}

// Int returns an integer field with fallback.
func Int(m map[string]any, key string, fallback int) int {
	if m == nil {
		return fallback
	}
	if n, ok := Number(m[key]); ok {
		return int(n)
	}
	return fallback
}

// Int64 returns an int64 field with fallback.
func Int64(m map[string]any, key string, fallback int64) int64 {
	if m == nil {
		return fallback
	}
	if n, ok := Number(m[key]); ok {
		return int64(n)
	}
	return fallback
}

// Has reports whether key exists in m.
func Has(m map[string]any, key string) bool {
	if m == nil {
		return false
	}
	_, ok := m[key]
	return ok
}

// IsFiniteNonNegative validates a finite non-negative number.
func IsFiniteNonNegative(v any) (float64, bool) {
	n, ok := Number(v)
	if !ok || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
		return 0, false
	}
	return n, true
}

// ParseTimeMillis converts an ISO timestamp string or numeric epoch to Unix ms.
func ParseTimeMillis(v any) (int64, bool) {
	switch t := v.(type) {
	case string:
		if t == "" {
			return 0, false
		}
		if parsed, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return parsed.UnixMilli(), true
		}
		if parsed, err := time.Parse("2006-01-02T15:04:05.000Z", t); err == nil {
			return parsed.UnixMilli(), true
		}
		return 0, false
	default:
		if n, ok := Number(v); ok {
			return int64(n), true
		}
	}
	return 0, false
}

// Int64Ptr returns a pointer to v.
func Int64Ptr(v int64) *int64 { return &v }

// StringPtr returns a pointer to v.
func StringPtr(v string) *string { return &v }

// CopyMap shallow-copies a map.
func CopyMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// DeepCopy clones arbitrary JSON-shaped data.
func DeepCopy(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = DeepCopy(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = DeepCopy(val)
		}
		return out
	default:
		return v
	}
}

// TrimPreview implements session-tree's 200-char preview truncation.
func TrimPreview(value string) string {
	const maxChars = 200
	runes := []rune(value)
	if len(runes) <= maxChars {
		return value
	}
	return string(runes[:maxChars-3]) + "..."
}

// ClampTail returns at most maxBytes trailing bytes.
func ClampTail(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	clipped := s[len(s)-maxBytes:]
	// Avoid splitting a UTF-8 sequence.
	for len(clipped) > 0 && (clipped[0]&0xC0) == 0x80 {
		clipped = clipped[1:]
	}
	return clipped
}

// SanitizeSessionName removes line breaks and trims.
func SanitizeSessionName(name string) string {
	replacer := strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ")
	return strings.TrimSpace(replacer.Replace(name))
}
