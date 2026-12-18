package transcript

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"

	"pimote/internal/jsonutil"
	"pimote/internal/protocol"
)

const previewChars = 2048

var boundedTextRoles = map[string]bool{
	"custom":            true,
	"bashExecution":     true,
	"branchSummary":     true,
	"compactionSummary": true,
	"system":            true,
}

var nativeInputs = map[string]bool{
	"read":     true,
	"write":    true,
	"edit":     true,
	"bash":     true,
	"codemode": true,
	"ask_user": true,
}

var markdownFenceRe = regexp.MustCompile("(?m)^ {0,3}(`{3,}|~{3,})([^\\r\\n]*)(?:\\r?\\n|$)")
var skillTagRe = regexp.MustCompile(`(?s)^(<skill\s+name="[^"]+"[^>]*>)(.*?)</skill>`)

func runeLen(s string) int { return utf8.RuneCountInString(s) }

func clipRunes(s string, limit int) (string, bool) {
	if runeLen(s) <= limit {
		return s, false
	}
	r := []rune(s)
	return string(r[:limit]) + "…", true
}

// LightMessage returns a bounded preview copy of msg, or msg itself when nothing was clipped.
func LightMessage(msg protocol.AgentMessage) protocol.AgentMessage {
	raw, err := json.Marshal(msg)
	if err != nil {
		return msg
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return msg
	}
	deferred := false

	clip := func(text string, limits ...int) string {
		limit := previewChars
		if len(limits) > 0 {
			limit = limits[0]
		}
		clipped, changed := clipRunes(text, limit)
		if changed {
			deferred = true
		}
		return clipped
	}

	var bounded func(value any) any
	var trimFields func(value any)
	var structured func(value any) any
	var payload func(value any) any

	bounded = func(value any) any {
		out, err := json.Marshal(value)
		if err == nil && len(out) <= 32*1024 {
			return value
		}
		deferred = true
		return nil
	}

	structured = func(value any) any {
		copyVal := jsonutil.DeepCopy(value)
		trimFields(copyVal)
		return bounded(copyVal)
	}

	payload = func(value any) any {
		if s, ok := value.(string); ok {
			return clip(s)
		}
		switch value.(type) {
		case map[string]any, []any:
			out, err := json.Marshal(value)
			if err == nil && runeLen(string(out)) > previewChars*2 {
				return clip(string(out))
			}
		}
		return value
	}

	trimFields = func(value any) {
		switch v := value.(type) {
		case map[string]any:
			for key, item := range v {
				if s, ok := item.(string); ok {
					if runeLen(s) > previewChars {
						v[key] = clip(s)
					}
					continue
				}
				if key == "edits" || key == "posts" {
					if arr, ok := item.([]any); ok && len(arr) > 4 {
						v[key] = arr[:4]
						deferred = true
						trimFields(v[key])
						continue
					}
				}
				trimFields(item)
			}
		case []any:
			for _, item := range v {
				trimFields(item)
			}
		}
	}

	role := jsonutil.Str(obj, "role")
	messageForBlock := func(block map[string]any) map[string]any {
		if jsonutil.Str(block, "type") == "image" {
			return block
		}
		light := jsonutil.CopyMap(block)
		if text, ok := light["text"].(string); ok && text != "" {
			switch {
			case jsonutil.Str(light, "type") == "thinking":
				light["text"] = clip(text, 256)
			case jsonutil.Str(light, "type") != "text" || boundedTextRoles[role]:
				light["text"] = clip(text)
			case role == "assistant":
				light["text"] = previewMarkdown(text, func(body string) string { return clip(body) })
			case role == "user":
				if loc := skillTagRe.FindStringSubmatchIndex(text); loc != nil {
					tag := text[loc[2]:loc[3]]
					body := text[loc[4]:loc[5]]
					light["text"] = tag + clip(body) + "</skill>" + text[loc[1]:]
				}
			}
		}
		switch jsonutil.Str(light, "type") {
		case "tool_call":
			toolName := jsonutil.Str(light, "toolName")
			args := light["args"]
			_, isMap := args.(map[string]any)
			if nativeInputs[toolName] && isMap {
				light["args"] = structured(args)
			} else {
				light["args"] = payload(args)
			}
			if presentation, ok := light["presentation"]; ok && presentation != nil {
				light["presentation"] = structured(presentation)
			}
		case "tool_result":
			if result, ok := light["result"]; ok {
				light["result"] = payload(result)
			}
		}
		if data, ok := light["data"]; ok && data != nil {
			dataMap, isMap := data.(map[string]any)
			toolName := jsonutil.Str(light, "toolName")
			if toolName == "codemode" && isMap && jsonutil.Has(dataMap, "calls") {
				if calls, ok := dataMap["calls"].([]any); ok {
					encoded, _ := json.Marshal(dataMap)
					if runeLen(string(encoded)) > previewChars*2 {
						light["data"] = bounded(map[string]any{"calls": codemodeSummaries(calls)})
						deferred = true
					} else {
						light["data"] = payload(data)
					}
				} else {
					light["data"] = payload(data)
				}
			} else if toolName == "pimote_render" {
				light["data"] = bounded(data)
			} else if isMap && (jsonutil.Has(dataMap, "question") || (toolName == "pimote_ask_manager" && jsonutil.Has(dataMap, "sessionId"))) {
				light["data"] = structured(data)
			} else {
				light["data"] = payload(data)
			}
		}
		return light
	}

	if content, ok := obj["content"].([]any); ok {
		blocks := make([]any, len(content))
		for i, rawBlock := range content {
			if block, ok := rawBlock.(map[string]any); ok {
				blocks[i] = messageForBlock(block)
			} else {
				blocks[i] = rawBlock
			}
		}
		obj["content"] = blocks
	}
	if details, ok := obj["details"]; ok && details != nil {
		if jsonutil.Str(obj, "customType") == "subagents" {
			if dm, ok := details.(map[string]any); ok && jsonutil.Has(dm, "boardPosts") {
				obj["details"] = structured(details)
			} else {
				obj["details"] = payload(details)
			}
		} else {
			obj["details"] = payload(details)
		}
	}
	if presentations, ok := obj["presentations"]; ok && presentations != nil {
		obj["presentations"] = structured(presentations)
	}
	if sections, ok := obj["sections"]; ok && sections != nil {
		obj["sections"] = structured(sections)
	}
	for _, key := range []string{"errorMessage", "command", "output"} {
		if s, ok := obj[key].(string); ok && s != "" {
			obj[key] = clip(s)
		}
	}
	if !deferred {
		return msg
	}
	obj["deferred"] = true
	encoded, err := json.Marshal(obj)
	if err != nil {
		return msg
	}
	var out protocol.AgentMessage
	if err := json.Unmarshal(encoded, &out); err != nil {
		return msg
	}
	return out
}

func previewMarkdown(text string, clip func(string) string) string {
	if runeLen(text) <= previewChars {
		return text
	}
	type openFence struct {
		marker string
		start  int
	}
	var open *openFence
	result := ""
	copied := 0
	for _, loc := range markdownFenceRe.FindAllStringSubmatchIndex(text, -1) {
		marker := text[loc[2]:loc[3]]
		info := text[loc[4]:loc[5]]
		matchStart, matchEnd := loc[0], loc[1]
		if open == nil {
			if strings.HasPrefix(marker, "`") && strings.Contains(info, "`") {
				continue
			}
			open = &openFence{marker: marker, start: matchEnd}
		} else if strings.HasPrefix(marker, open.marker) && strings.TrimSpace(info) == "" {
			if matchStart-open.start > previewChars {
				result += text[copied:open.start] + clip(text[open.start:matchStart]) + "\n"
				copied = matchStart
			}
			open = nil
		}
	}
	if copied > 0 {
		return result + text[copied:]
	}
	return text
}

func codemodeSummaries(calls []any) []any {
	out := make([]any, 0, len(calls))
	ids := map[string]bool{}
	for _, raw := range calls {
		call, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		id, idOK := jsonutil.String(call, "id")
		name, nameOK := jsonutil.String(call, "name")
		status, _ := jsonutil.String(call, "status")
		if !idOK || !nameOK || (status != "running" && status != "ok" && status != "error" && status != "cancelled") {
			continue
		}
		unique := id
		for suffix := 2; ids[unique]; suffix++ {
			unique = id + "#" + itoa(suffix)
		}
		ids[unique] = true
		args, _ := jsonutil.String(call, "args")
		argsPreview := args
		if runeLen(argsPreview) > 160 {
			r := []rune(argsPreview)
			argsPreview = string(r[:160]) + "…"
		}
		summary := map[string]any{"id": unique, "name": name, "argsPreview": argsPreview, "status": status}
		if duration, ok := jsonutil.IsFiniteNonNegative(call["durationMs"]); ok {
			summary["durationMs"] = duration
		}
		out = append(out, summary)
		if len(out) >= 32 {
			break
		}
	}
	for _, raw := range out {
		if m, ok := raw.(map[string]any); ok {
			if preview, ok := m["argsPreview"]; ok {
				delete(m, "argsPreview")
				m["args"] = preview
			}
		}
	}
	return out
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits []byte
	for n > 0 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
		n /= 10
	}
	return string(digits)
}
