// Package mapping converts Pi session entries and messages to Pimote wire shapes.
package mapping

import (
	"encoding/base64"
	"encoding/json"
	"strings"

	"pimote/internal/images"
	"pimote/internal/jsonutil"
	"pimote/internal/protocol"
)

// Mapper maps Pi records using an image registry.
type Mapper struct {
	Images *images.Registry
}

// New creates a Mapper.
func New(img *images.Registry) *Mapper {
	return &Mapper{Images: img}
}

// MapUsage validates and converts a raw Pi usage object.
func MapUsage(raw any) *protocol.Usage {
	usage, ok := jsonutil.Map(raw)
	if !ok {
		return nil
	}
	costRaw, ok := jsonutil.Map(usage["cost"])
	if !ok {
		return nil
	}
	read := func(m map[string]any, key string) (float64, bool) {
		v, ok := jsonutil.IsFiniteNonNegative(m[key])
		return v, ok
	}
	input, ok1 := read(usage, "input")
	output, ok2 := read(usage, "output")
	cacheRead, ok3 := read(usage, "cacheRead")
	cacheWrite, ok4 := read(usage, "cacheWrite")
	totalTokens, ok5 := read(usage, "totalTokens")
	costInput, ok6 := read(costRaw, "input")
	costOutput, ok7 := read(costRaw, "output")
	costCacheRead, ok8 := read(costRaw, "cacheRead")
	costCacheWrite, ok9 := read(costRaw, "cacheWrite")
	costTotal, ok10 := read(costRaw, "total")
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7 && ok8 && ok9 && ok10) {
		return nil
	}
	mapped := &protocol.Usage{
		Input:       input,
		Output:      output,
		CacheRead:   cacheRead,
		CacheWrite:  cacheWrite,
		TotalTokens: totalTokens,
		Cost: protocol.UsageCost{
			Input:      costInput,
			Output:     costOutput,
			CacheRead:  costCacheRead,
			CacheWrite: costCacheWrite,
			Total:      costTotal,
		},
	}
	if v, ok := jsonutil.IsFiniteNonNegative(usage["cacheWrite1h"]); ok {
		mapped.CacheWrite1h = &v
	}
	if v, ok := jsonutil.IsFiniteNonNegative(usage["reasoning"]); ok {
		mapped.Reasoning = &v
	}
	return mapped
}

// MapAgentMessageUsage returns usage for assistant or tool-result messages.
func MapAgentMessageUsage(msg map[string]any) *protocol.Usage {
	if msg == nil {
		return nil
	}
	role := jsonutil.Str(msg, "role")
	if role != "assistant" && role != "toolResult" {
		return nil
	}
	return MapUsage(msg["usage"])
}

func isRecord(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok && m != nil
}

func (m *Mapper) mapImageContent(item map[string]any) (*protocol.ImageContent, bool) {
	data, ok := item["data"].(string)
	if !ok || len(data) > protocol.MaxImageBase64Length {
		return nil, false
	}
	mimeType := jsonutil.Str(item, "mimeType")
	decoded, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, false
	}
	url, ok := m.Images.Register(mimeType, decoded)
	if !ok {
		return nil, false
	}
	return &protocol.ImageContent{URL: url, MimeType: mimeType}, true
}

// MapContentBlocks maps a Pi message content field.
func (m *Mapper) MapContentBlocks(content any) []protocol.MessageContent {
	if s, ok := content.(string); ok {
		if s == "" {
			return []protocol.MessageContent{}
		}
		return []protocol.MessageContent{{Type: "text", Text: s}}
	}
	items, ok := content.([]any)
	if !ok {
		return []protocol.MessageContent{}
	}
	out := make([]protocol.MessageContent, 0, len(items))
	for _, raw := range items {
		item, ok := isRecord(raw)
		if !ok {
			continue
		}
		switch jsonutil.Str(item, "type") {
		case "text":
			out = append(out, protocol.MessageContent{Type: "text", Text: jsonutil.Str(item, "text")})
		case "thinking":
			out = append(out, protocol.MessageContent{Type: "thinking", Text: jsonutil.Str(item, "thinking")})
		case "toolCall":
			out = append(out, protocol.MessageContent{
				Type:       "tool_call",
				ToolCallID: jsonutil.Str(item, "id"),
				ToolName:   jsonutil.Str(item, "name"),
				Args:       item["arguments"],
			})
		case "image":
			if img, ok := m.mapImageContent(item); ok {
				out = append(out, protocol.MessageContent{Type: "image", Image: img})
			} else {
				out = append(out, protocol.MessageContent{Type: "text", Text: protocol.ImageTooLargePlaceholder})
			}
		}
	}
	return out
}

func stringOrNil(m map[string]any, key string) (string, bool) {
	if m == nil {
		return "", false
	}
	v, ok := m[key].(string)
	return v, ok
}

// MapAgentMessage maps one Pi agent message to the Pimote wire shape.
func (m *Mapper) MapAgentMessage(msg map[string]any) protocol.AgentMessage {
	if msg == nil {
		return protocol.AgentMessage{Role: "unknown", Content: []protocol.MessageContent{}}
	}
	role := jsonutil.Str(msg, "role")
	switch role {
	case "toolResult":
		var texts []string
		var imgs []protocol.ImageContent
		if items, ok := msg["content"].([]any); ok {
			for _, raw := range items {
				item, ok := isRecord(raw)
				if !ok {
					continue
				}
				switch jsonutil.Str(item, "type") {
				case "text":
					texts = append(texts, jsonutil.Str(item, "text"))
				case "image":
					if img, ok := m.mapImageContent(item); ok {
						imgs = append(imgs, *img)
					} else {
						texts = append(texts, protocol.ImageTooLargePlaceholder)
					}
				}
			}
		}
		block := protocol.MessageContent{
			Type:       "tool_result",
			ToolCallID: jsonutil.Str(msg, "toolCallId"),
			ToolName:   jsonutil.Str(msg, "toolName"),
		}
		if len(texts) > 0 {
			block.Result = strings.Join(texts, "\n")
		}
		if len(imgs) > 0 {
			block.Images = imgs
		}
		if details, ok := msg["details"]; ok && details != nil {
			block.Data = details
		}
		if jsonutil.Bool(msg, "isError") {
			block.IsError = true
		}
		if d, ok := jsonutil.Number(msg["durationMs"]); ok {
			block.DurationMs = &d
		}
		mapped := protocol.AgentMessage{
			Role:    "toolResult",
			Content: []protocol.MessageContent{block},
		}
		if ts, ok := jsonutil.ParseTimeMillis(msg["timestamp"]); ok {
			mapped.CreatedAtMs = &ts
		}
		mapped.Usage = MapAgentMessageUsage(msg)
		return mapped

	case "custom":
		mapped := protocol.AgentMessage{
			Role:       "custom",
			Content:    m.MapContentBlocks(msg["content"]),
			CustomType: jsonutil.Str(msg, "customType"),
		}
		display := jsonutil.Bool(msg, "display")
		mapped.Display = &display
		if details, ok := msg["details"]; ok {
			mapped.Details = details
		}
		return mapped

	case "assistant":
		content := m.MapContentBlocks(msg["content"])
		mapped := protocol.AgentMessage{Role: "assistant", Content: content}
		if jsonutil.Str(msg, "stopReason") == "aborted" {
			mapped.Aborted = true
		}
		if errMsg, ok := stringOrNil(msg, "errorMessage"); ok {
			mapped.ErrorMessage = errMsg
		}
		mapped.Usage = MapAgentMessageUsage(msg)
		return mapped

	case "user":
		mapped := protocol.AgentMessage{Role: "user", Content: m.MapContentBlocks(msg["content"])}
		if ts, ok := jsonutil.ParseTimeMillis(msg["timestamp"]); ok {
			mapped.CreatedAtMs = &ts
		}
		return mapped

	case "bashExecution":
		command := jsonutil.Str(msg, "command")
		output := jsonutil.Str(msg, "output")
		mapped := protocol.AgentMessage{
			Role:      "bashExecution",
			Content:   []protocol.MessageContent{{Type: "text", Text: "$ " + command + "\n" + output}},
			Command:   command,
			Output:    output,
			Cancelled: jsonutil.Bool(msg, "cancelled"),
			Truncated: jsonutil.Bool(msg, "truncated"),
		}
		if v, ok := jsonutil.Number(msg["exitCode"]); ok {
			exitCode := int(v)
			mapped.ExitCode = &exitCode
		}
		if p, ok := msg["fullOutputPath"].(string); ok {
			mapped.FullOutputPath = p
		}
		if ex, ok := msg["excludeFromContext"].(bool); ok {
			mapped.ExcludeFromContext = &ex
		}
		return mapped

	case "branchSummary", "compactionSummary":
		summary := jsonutil.Str(msg, "summary")
		mapped := protocol.AgentMessage{Role: role, Content: []protocol.MessageContent{}}
		if summary != "" {
			mapped.Content = []protocol.MessageContent{{Type: "text", Text: summary}}
		}
		return mapped

	case "system":
		mapped := protocol.AgentMessage{Role: "system", Content: m.MapContentBlocks(msg["content"])}
		if sections, ok := msg["sections"].(map[string]any); ok && len(sections) > 0 {
			mapped.Sections = sections
		}
		return mapped
	}
	return protocol.AgentMessage{Role: "unknown", Content: []protocol.MessageContent{}}
}

// MapAgentMessages maps a message list, omitting the leading system message.
func (m *Mapper) MapAgentMessages(messages []map[string]any) []protocol.AgentMessage {
	out := make([]protocol.AgentMessage, 0, len(messages))
	seenSystem := false
	for _, msg := range messages {
		if jsonutil.Str(msg, "role") == "system" && !seenSystem {
			seenSystem = true
			continue
		}
		out = append(out, m.MapAgentMessage(msg))
	}
	return out
}

// CustomEntryDisplayText renders arbitrary custom entry data generically.
func CustomEntryDisplayText(data any) (string, bool) {
	if s, ok := data.(string); ok {
		if s == "" {
			return "", false
		}
		return s, true
	}
	if rec, ok := data.(map[string]any); ok {
		for _, key := range []string{"text", "markdown", "content"} {
			if v, ok := rec[key].(string); ok && v != "" {
				return v, true
			}
		}
		encoded, err := json.MarshalIndent(rec, "", "  ")
		if err != nil {
			return "", false
		}
		text := string(encoded)
		if text == "{}" {
			return "", false
		}
		return text, true
	}
	return "", false
}

// MapCustomEntry maps a persisted custom entry to a display-only message.
func (m *Mapper) MapCustomEntry(entry map[string]any) protocol.AgentMessage {
	text, hasText := CustomEntryDisplayText(entry["data"])
	mapped := protocol.AgentMessage{
		Role:       "custom",
		Content:    []protocol.MessageContent{},
		CustomType: jsonutil.Str(entry, "customType"),
		FromEntry:  true,
		EntryID:    jsonutil.Str(entry, "id"),
	}
	display := true
	mapped.Display = &display
	if hasText {
		mapped.Content = []protocol.MessageContent{{Type: "text", Text: text}}
	}
	if details, ok := entry["details"]; ok && details != nil {
		mapped.Details = details
	}
	return mapped
}

// EntryToContextMessages mirrors the Pi SDK's sessionEntryToContextMessages.
func EntryToContextMessages(entry map[string]any) []map[string]any {
	if entry == nil {
		return nil
	}
	switch jsonutil.Str(entry, "type") {
	case "message":
		msg, ok := jsonutil.Map(entry["message"])
		if !ok {
			return nil
		}
		out := jsonutil.CopyMap(msg)
		role := jsonutil.Str(out, "role")
		if out["content"] == nil {
			switch role {
			case "system":
				out["content"] = ""
			case "user", "assistant", "toolResult":
				out["content"] = []any{}
			}
		}
		return []map[string]any{out}
	case "custom_message":
		msg := map[string]any{
			"role":       "custom",
			"customType": entry["customType"],
			"content":    entry["content"],
		}
		if msg["content"] == nil {
			msg["content"] = []any{}
		}
		msg["display"] = jsonutil.Bool(entry, "display")
		if details, ok := entry["details"]; ok {
			msg["details"] = details
		}
		if ts, ok := jsonutil.ParseTimeMillis(entry["timestamp"]); ok {
			msg["timestamp"] = ts
		}
		return []map[string]any{msg}
	case "branch_summary":
		summary := jsonutil.Str(entry, "summary")
		if summary == "" {
			return nil
		}
		msg := map[string]any{
			"role":    "branchSummary",
			"summary": summary,
			"fromId":  entry["fromId"],
		}
		if ts, ok := jsonutil.ParseTimeMillis(entry["timestamp"]); ok {
			msg["timestamp"] = ts
		}
		return []map[string]any{msg}
	case "compaction":
		summary := jsonutil.Str(entry, "summary")
		summaryMsg := map[string]any{
			"role":         "compactionSummary",
			"summary":      summary,
			"tokensBefore": entry["tokensBefore"],
		}
		if ts, ok := jsonutil.ParseTimeMillis(entry["timestamp"]); ok {
			summaryMsg["timestamp"] = ts
		}
		if sys, ok := jsonutil.Map(entry["systemMessage"]); ok {
			return []map[string]any{sys, summaryMsg}
		}
		return []map[string]any{summaryMsg}
	}
	return nil
}

// MapContextEntries maps compaction-aware context entries to wire messages.
func (m *Mapper) MapContextEntries(entries []map[string]any, visible func(string) bool) []protocol.AgentMessage {
	out := make([]protocol.AgentMessage, 0, len(entries))
	seenSystem := false
	for _, entry := range entries {
		entryType := jsonutil.Str(entry, "type")
		if entryType == "custom" && visible != nil && visible(jsonutil.Str(entry, "customType")) {
			out = append(out, m.MapCustomEntry(entry))
			continue
		}
		messages := EntryToContextMessages(entry)
		for _, msg := range messages {
			role := jsonutil.Str(msg, "role")
			if role == "system" && !seenSystem {
				seenSystem = true
				continue
			}
			mapped := m.MapAgentMessage(msg)
			mapped.EntryID = jsonutil.Str(entry, "id")
			if entryType == "message" && role == "user" {
				if sub, ok := jsonutil.Map(entry["submission"]); ok {
					mapped.SubmissionID = jsonutil.Str(sub, "id")
					mapped.Username = jsonutil.Str(sub, "username")
				}
			}
			out = append(out, mapped)
		}
	}
	return out
}

// ExtractMessageEntryIDs mirrors buildContextEntries ordering for message IDs.
func ExtractMessageEntryIDs(branch []map[string]any, visible func(string) bool) []string {
	var compaction map[string]any
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") == "compaction" {
			compaction = entry
		}
	}
	ids := make([]string, 0, len(branch))
	seenSystemEntry := false
	appendID := func(entry map[string]any) {
		entryType := jsonutil.Str(entry, "type")
		switch entryType {
		case "message":
			msg, _ := jsonutil.Map(entry["message"])
			if jsonutil.Str(msg, "role") == "system" && !seenSystemEntry {
				seenSystemEntry = true
				return
			}
			ids = append(ids, jsonutil.Str(entry, "id"))
		case "custom_message":
			ids = append(ids, jsonutil.Str(entry, "id"))
		case "branch_summary":
			if jsonutil.Str(entry, "summary") != "" {
				ids = append(ids, jsonutil.Str(entry, "id"))
			}
		case "custom":
			if visible != nil && visible(jsonutil.Str(entry, "customType")) {
				ids = append(ids, jsonutil.Str(entry, "id"))
			}
		}
	}
	if compaction != nil {
		ids = append(ids, jsonutil.Str(compaction, "id"))
		compactionID := jsonutil.Str(compaction, "id")
		compactionIdx := -1
		for i, entry := range branch {
			if jsonutil.Str(entry, "type") == "compaction" && jsonutil.Str(entry, "id") == compactionID {
				compactionIdx = i
				break
			}
		}
		if compactionIdx < 0 {
			return ids
		}
		firstKeptID := jsonutil.Str(compaction, "firstKeptEntryId")
		foundFirstKept := false
		for i := 0; i < compactionIdx; i++ {
			if jsonutil.Str(branch[i], "id") == firstKeptID {
				foundFirstKept = true
			}
			if foundFirstKept {
				appendID(branch[i])
			}
		}
		for i := compactionIdx + 1; i < len(branch); i++ {
			appendID(branch[i])
		}
	} else {
		for _, entry := range branch {
			appendID(entry)
		}
	}
	return ids
}

// ToolOutputText extracts text blocks from a tool result or partial result.
func ToolOutputText(value any) string {
	if s, ok := value.(string); ok {
		return s
	}
	rec, ok := isRecord(value)
	if !ok {
		return ""
	}
	items, ok := rec["content"].([]any)
	if !ok {
		return ""
	}
	parts := make([]string, 0, len(items))
	for _, raw := range items {
		item, ok := isRecord(raw)
		if !ok {
			continue
		}
		if jsonutil.Str(item, "type") == "text" {
			if text, ok := item["text"].(string); ok {
				parts = append(parts, text)
			}
		}
	}
	return strings.Join(parts, "\n")
}

// LimitToolExecutionResultImages bounds/rewrites image payloads in a tool result.
func (m *Mapper) LimitToolExecutionResultImages(result any) any {
	original, ok := isRecord(result)
	if !ok {
		return result
	}
	rawContent, hasContent := original["content"].([]any)
	content := make([]any, 0, len(rawContent))
	if hasContent {
		content = append(content, rawContent...)
	}
	changed := false
	boundedContent := make([]any, len(content))
	for i, raw := range content {
		block, ok := isRecord(raw)
		if !ok {
			boundedContent[i] = raw
			continue
		}
		if jsonutil.Str(block, "type") != "image" {
			boundedContent[i] = raw
			continue
		}
		data, ok := block["data"].(string)
		if !ok {
			boundedContent[i] = raw
			continue
		}
		changed = true
		mimeType := jsonutil.Str(block, "mimeType")
		if len(data) > protocol.MaxImageBase64Length || !strings.HasPrefix(mimeType, "image/") {
			boundedContent[i] = map[string]any{"type": "text", "text": protocol.ImageTooLargePlaceholder}
			continue
		}
		decoded, err := base64.StdEncoding.DecodeString(data)
		if err != nil {
			boundedContent[i] = map[string]any{"type": "text", "text": protocol.ImageTooLargePlaceholder}
			continue
		}
		if url, ok := m.Images.Register(mimeType, decoded); ok {
			boundedContent[i] = map[string]any{"type": "image", "url": url, "mimeType": mimeType}
		} else {
			boundedContent[i] = map[string]any{"type": "text", "text": protocol.ImageTooLargePlaceholder}
		}
	}
	structuredRaw := original["structuredContent"]
	structured, structuredIsMap := isRecord(structuredRaw)
	structuredContent := structuredRaw
	structuredChanged := false
	oversizedStructuredImage := false
	if structuredIsMap && jsonutil.Str(structured, "type") == "image" {
		if data, ok := structured["data"].(string); ok {
			changed = true
			structuredChanged = true
			mimeType := jsonutil.Str(structured, "mimeType")
			if len(data) > protocol.MaxImageBase64Length || !strings.HasPrefix(mimeType, "image/") {
				oversizedStructuredImage = true
				structuredContent = nil
			} else {
				decoded, err := base64.StdEncoding.DecodeString(data)
				if err != nil {
					oversizedStructuredImage = true
					structuredContent = nil
				} else if url, ok := m.Images.Register(mimeType, decoded); ok {
					structuredContent = map[string]any{"type": "image", "url": url, "mimeType": mimeType}
				} else {
					oversizedStructuredImage = true
					structuredContent = nil
				}
			}
		}
	}
	if !changed {
		return result
	}
	if oversizedStructuredImage {
		hasText := false
		for _, raw := range boundedContent {
			if block, ok := isRecord(raw); ok && jsonutil.Str(block, "type") == "text" {
				hasText = true
				break
			}
		}
		if !hasText {
			boundedContent = append(boundedContent, map[string]any{"type": "text", "text": protocol.ImageTooLargePlaceholder})
		}
	}
	bounded := jsonutil.CopyMap(original)
	if hasContent || oversizedStructuredImage {
		bounded["content"] = boundedContent
	}
	if structuredChanged || oversizedStructuredImage {
		if structuredContent == nil {
			delete(bounded, "structuredContent")
		} else {
			bounded["structuredContent"] = structuredContent
		}
	}
	return bounded
}

// BuildContextEntries replays the Pi SDK's compaction-aware branch projection.
// branch must be the root-to-leaf path.
func BuildContextEntries(branch []map[string]any) []map[string]any {
	var compaction map[string]any
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") == "compaction" {
			compaction = entry
		}
	}
	if compaction == nil {
		return append([]map[string]any{}, branch...)
	}
	compactionID := jsonutil.Str(compaction, "id")
	compactionIdx := -1
	for i, entry := range branch {
		if jsonutil.Str(entry, "type") == "compaction" && jsonutil.Str(entry, "id") == compactionID {
			compactionIdx = i
			break
		}
	}
	if compactionIdx < 0 {
		return append([]map[string]any{}, branch...)
	}
	ctx := []map[string]any{compaction}
	firstKeptID := jsonutil.Str(compaction, "firstKeptEntryId")
	foundFirstKept := false
	for i := 0; i < compactionIdx; i++ {
		entry := branch[i]
		if jsonutil.Str(entry, "id") == firstKeptID {
			foundFirstKept = true
		}
		if !foundFirstKept {
			continue
		}
		if jsonutil.Str(entry, "type") == "message" {
			if msg, ok := jsonutil.Map(entry["message"]); ok && jsonutil.Str(msg, "role") == "system" {
				continue
			}
		}
		ctx = append(ctx, entry)
	}
	ctx = append(ctx, branch[compactionIdx+1:]...)
	return ctx
}
