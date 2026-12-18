// Package eventbuffer maps pi events into Pimote wire events and buffers them
// for cursor-based reconnect replay.
package eventbuffer

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"pimote/internal/jsonutil"
	"pimote/internal/mapping"
	"pimote/internal/protocol"
)

const (
	MaxReplayCursorAdvance = int64(1) << 40
	MinCursorHeadroom      = int64(1) << 32
	MaxReplayBytes         = 255 * 1024
)

type BufferEntry struct {
	Cursor  int64
	Event   any
	byteLen int
}

type MapperFunc func(entry map[string]any) protocol.AgentMessage

type EventBuffer struct {
	mu sync.Mutex

	ReplayID string

	capacity int
	mapper   *mapping.Mapper

	buffer []BufferEntry
	head   int
	tail   int
	count  int

	hasBufferedEvent bool
	cursor           int64
	replayFloor      int64
	baseCursor       int64

	pendingPromptEcho        string
	hasPendingPromptEcho     bool
	metadataSentSinceTurnEnd bool
	lastEmittedUpdateUsage   *protocol.Usage

	GetMessageEntryIDs func() []string
	GetSessionMeta     func() *protocol.SessionMeta
	IsCustomVisible    func(customType string) bool
}

func New(capacity int, mapper *mapping.Mapper, baseCursor int64) *EventBuffer {
	if capacity <= 0 {
		capacity = 1000
	}
	if mapper == nil {
		mapper = mapping.New(nil)
	}
	return &EventBuffer{
		ReplayID:    NewUUID(),
		capacity:    capacity,
		mapper:      mapper,
		buffer:      make([]BufferEntry, capacity),
		cursor:      baseCursor,
		replayFloor: baseCursor,
		baseCursor:  baseCursor,
	}
}

func NewUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func nowISO() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}

func (b *EventBuffer) CurrentCursor() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cursor
}

func (b *EventBuffer) ReplayFloor() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.replayFloor
}

func (b *EventBuffer) ExpectPromptEcho(clientMessageID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pendingPromptEcho = clientMessageID
	b.hasPendingPromptEcho = true
}

func (b *EventBuffer) InvalidateReplay() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cursor++
	b.replayFloor = b.cursor
}

func (b *EventBuffer) EnsureReplayCursorAtLeast(cursor int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if cursor < 0 || cursor > b.cursor && cursor-b.cursor > MaxReplayCursorAdvance {
		return false
	}
	if cursor > b.cursor {
		b.cursor = cursor
		b.replayFloor = cursor
	}
	return true
}

func sameUsage(left, right *protocol.Usage) bool {
	if left == right {
		return true
	}
	if left == nil || right == nil {
		return false
	}
	if left.Input != right.Input || left.Output != right.Output || left.CacheRead != right.CacheRead ||
		left.CacheWrite != right.CacheWrite || left.TotalTokens != right.TotalTokens || left.Cost != right.Cost {
		return false
	}
	if (left.CacheWrite1h == nil) != (right.CacheWrite1h == nil) {
		return false
	}
	if left.CacheWrite1h != nil && *left.CacheWrite1h != *right.CacheWrite1h {
		return false
	}
	if (left.Reasoning == nil) != (right.Reasoning == nil) {
		return false
	}
	if left.Reasoning != nil && *left.Reasoning != *right.Reasoning {
		return false
	}
	return true
}

func (b *EventBuffer) Publish(event any, buf bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if buf {
		b.pushToBuffer(event)
	}
}

// OnEvent maps one pi RPC session event and forwards it live. Non-streaming events are buffered.
func (b *EventBuffer) OnEvent(raw map[string]any, sessionID string, sendLive func(any)) {
	eventType := jsonutil.Str(raw, "type")
	b.mu.Lock()
	var cursor int64
	if eventType == "bash_execution_update" {
		cursor = b.cursor
	} else {
		b.cursor++
		cursor = b.cursor
	}
	mapped := b.mapEventLocked(raw, sessionID, cursor)
	if mapped == nil {
		b.mu.Unlock()
		return
	}
	b.bufferIfReplayableLocked(mapped)
	b.mu.Unlock()
	if sendLive != nil {
		sendLive(mapped)
	}
}

func (b *EventBuffer) mapEventLocked(raw map[string]any, sessionID string, cursor int64) any {
	eventType := jsonutil.Str(raw, "type")
	base := map[string]any{
		"sessionId": sessionID,
		"cursor":    cursor,
		"timestamp": nowISO(),
	}
	build := func(t string, fields map[string]any) map[string]any {
		out := make(map[string]any, len(base)+len(fields)+1)
		for k, v := range base {
			out[k] = v
		}
		out["type"] = t
		for k, v := range fields {
			if v == nil {
				continue
			}
			if s, ok := v.(string); ok && s == "" {
				continue
			}
			out[k] = v
		}
		return out
	}
	switch eventType {
	case "agent_start":
		b.metadataSentSinceTurnEnd = false
		b.lastEmittedUpdateUsage = nil
		return build("agent_start", nil)

	case "agent_end":
		fields := map[string]any{}
		if jsonutil.Bool(raw, "willRetry") {
			fields["willRetry"] = true
		} else if b.GetMessageEntryIDs != nil {
			if ids := b.GetMessageEntryIDs(); len(ids) > 0 {
				fields["messageEntryIds"] = ids
			}
		}
		return build("agent_end", fields)

	case "turn_start":
		return build("turn_start", nil)

	case "turn_end":
		fields := map[string]any{}
		var meta *protocol.SessionMeta
		if b.GetSessionMeta != nil {
			meta = b.GetSessionMeta()
		}
		b.metadataSentSinceTurnEnd = meta != nil
		if meta != nil {
			fields["meta"] = meta
		}
		return build("turn_end", fields)

	case "message_start":
		msg, _ := jsonutil.Map(raw["message"])
		role := jsonutil.Str(msg, "role")
		fields := map[string]any{"role": role}
		if role == "assistant" {
			if usage := mapping.MapAgentMessageUsage(msg); usage != nil {
				fields["usage"] = usage
			}
		}
		if role == "custom" {
			if ct, ok := jsonutil.String(msg, "customType"); ok {
				fields["customType"] = ct
			}
			if display, ok := msg["display"].(bool); ok {
				fields["display"] = display
			}
		}
		if role == "user" && b.hasPendingPromptEcho {
			fields["clientMessageId"] = b.pendingPromptEcho
		}
		return build("message_start", fields)

	case "message_update":
		return b.mapMessageUpdateLocked(raw, sessionID, cursor)

	case "message_end":
		b.lastEmittedUpdateUsage = nil
		msg, _ := jsonutil.Map(raw["message"])
		var clientMessageID string
		if jsonutil.Str(msg, "role") == "user" && b.hasPendingPromptEcho {
			clientMessageID = b.pendingPromptEcho
			b.pendingPromptEcho = ""
			b.hasPendingPromptEcho = false
		}
		fields := map[string]any{}
		if msg != nil {
			fields["message"] = b.mapper.MapAgentMessage(msg)
		} else {
			fields["message"] = protocol.AgentMessage{Role: "assistant", Content: []protocol.MessageContent{}}
		}
		if clientMessageID != "" {
			fields["clientMessageId"] = clientMessageID
		}
		return build("message_end", fields)

	case "tool_execution_start":
		return build("tool_execution_start", map[string]any{
			"toolName":   jsonutil.Str(raw, "toolName"),
			"toolCallId": jsonutil.Str(raw, "toolCallId"),
			"args":       raw["args"],
		})

	case "tool_execution_update":
		partial := raw["partialResult"]
		if s, ok := partial.(string); ok {
			return build("tool_execution_update", map[string]any{
				"toolCallId": jsonutil.Str(raw, "toolCallId"),
				"content":    s,
			})
		}
		text := mapping.ToolOutputText(partial)
		if len(text) > 64*1024 {
			text = jsonutil.ClampTail(text, 64*1024)
		}
		return build("tool_execution_update", map[string]any{
			"toolCallId": jsonutil.Str(raw, "toolCallId"),
			"content":    text,
			"replace":    true,
		})

	case "tool_execution_end":
		fields := map[string]any{
			"toolCallId": jsonutil.Str(raw, "toolCallId"),
			"result":     b.mapper.LimitToolExecutionResultImages(raw["result"]),
		}
		if jsonutil.Bool(raw, "isError") {
			fields["isError"] = true
		}
		if duration, ok := jsonutil.Number(raw["durationMs"]); ok {
			fields["durationMs"] = duration
		}
		return build("tool_execution_end", fields)

	case "compaction_start":
		return build("auto_compaction_start", map[string]any{"reason": jsonutil.Str(raw, "reason")})

	case "compaction_end":
		fields := map[string]any{
			"result":    raw["result"],
			"aborted":   jsonutil.Bool(raw, "aborted"),
			"willRetry": jsonutil.Bool(raw, "willRetry"),
		}
		if errMsg := jsonutil.Str(raw, "errorMessage"); errMsg != "" {
			fields["errorMessage"] = errMsg
		}
		if b.GetSessionMeta != nil {
			if meta := b.GetSessionMeta(); meta != nil {
				fields["meta"] = meta
			}
		}
		return build("auto_compaction_end", fields)

	case "auto_retry_start":
		return build("auto_retry_start", map[string]any{
			"attempt":      jsonutil.Int(raw, "attempt", 0),
			"maxAttempts":  jsonutil.Int(raw, "maxAttempts", 0),
			"delayMs":      jsonutil.Int(raw, "delayMs", 0),
			"errorMessage": jsonutil.Str(raw, "errorMessage"),
		})

	case "auto_retry_end":
		fields := map[string]any{
			"success": jsonutil.Bool(raw, "success"),
			"attempt": jsonutil.Int(raw, "attempt", 0),
		}
		if finalError := jsonutil.Str(raw, "finalError"); finalError != "" {
			fields["finalError"] = finalError
		}
		return build("auto_retry_end", fields)

	case "tree_navigation_start":
		return build("tree_navigation_start", map[string]any{
			"targetId":    jsonutil.Str(raw, "targetId"),
			"summarizing": jsonutil.Bool(raw, "summarizing"),
		})

	case "tree_navigation_end":
		return build("tree_navigation_end", nil)

	case "agent_settled":
		b.pendingPromptEcho = ""
		b.hasPendingPromptEcho = false
		b.lastEmittedUpdateUsage = nil
		fields := map[string]any{}
		aborted := jsonutil.Bool(raw, "aborted")
		if aborted {
			fields["aborted"] = true
		}
		if (aborted || !b.metadataSentSinceTurnEnd) && b.GetSessionMeta != nil {
			if meta := b.GetSessionMeta(); meta != nil {
				fields["meta"] = meta
			}
		}
		b.metadataSentSinceTurnEnd = false
		return build("agent_settled", fields)

	case "entry_appended":
		entry, _ := jsonutil.Map(raw["entry"])
		if entry == nil || jsonutil.Str(entry, "type") != "custom" {
			return nil
		}
		customType := jsonutil.Str(entry, "customType")
		if b.IsCustomVisible != nil && !b.IsCustomVisible(customType) {
			return nil
		}
		return build("custom_entry", map[string]any{"message": b.mapper.MapCustomEntry(entry)})

	case "queue_update":
		steering := stringSlice(raw["steering"])
		followUp := stringSlice(raw["followUp"])
		return build("queue_update", map[string]any{"steering": steering, "followUp": followUp})

	case "message_persisted", "queued_user_message_taken", "session_info_changed", "thinking_level_changed",
		"summarization_retry_scheduled", "summarization_retry_attempt_start", "summarization_retry_finished",
		"message_update_usage", "presentation_update", "codemode_call_update":
		return nil

	case "bash_execution_update":
		fields := map[string]any{"delta": jsonutil.Str(raw, "delta")}
		if id, ok := jsonutil.String(raw, "id"); ok {
			fields["id"] = id
		}
		out := map[string]any{
			"sessionId": sessionID,
			"timestamp": base["timestamp"],
			"type":      "bash_execution_update",
			"delta":     fields["delta"],
		}
		if id, ok := fields["id"]; ok {
			out["id"] = id
		}
		return out
	}
	return nil
}

func (b *EventBuffer) mapMessageUpdateLocked(raw map[string]any, sessionID string, cursor int64) any {
	ame, _ := jsonutil.Map(raw["assistantMessageEvent"])
	if ame == nil {
		// Some records carry the SDK shape directly under the event.
		ame = raw
	}
	ameType := jsonutil.Str(ame, "type")
	contentIndex := jsonutil.Int(ame, "contentIndex", 0)
	contentType := "text"
	if strings.HasPrefix(ameType, "thinking_") {
		contentType = "thinking"
	} else if strings.HasPrefix(ameType, "toolcall_") {
		contentType = "tool_call"
	}
	subtype := "delta"
	if strings.HasSuffix(ameType, "_start") {
		subtype = "start"
	} else if strings.HasSuffix(ameType, "_end") {
		subtype = "end"
	}
	delta := jsonutil.Str(ame, "delta")

	var usage *protocol.Usage
	if u, ok := jsonutil.Map(raw["usage"]); ok {
		usage = mapping.MapUsage(u)
	}
	if usage == nil {
		if msg, ok := jsonutil.Map(raw["message"]); ok {
			usage = mapping.MapAgentMessageUsage(msg)
		}
	}
	if usage == nil {
		if partial, ok := jsonutil.Map(ame["partial"]); ok {
			usage = mapping.MapAgentMessageUsage(partial)
		}
	}

	out := map[string]any{
		"type":         "message_update",
		"sessionId":    sessionID,
		"cursor":       cursor,
		"timestamp":    nowISO(),
		"contentIndex": contentIndex,
		"subtype":      subtype,
		"content": map[string]any{
			"type": contentType,
			"text": delta,
		},
	}
	if usage != nil && !sameUsage(usage, b.lastEmittedUpdateUsage) {
		out["usage"] = usage
		b.lastEmittedUpdateUsage = usage
	}
	if contentType == "tool_call" && subtype == "start" {
		// RPC mode's toJsonAssistantMessageEvent adds id/toolName directly.
		if id := jsonutil.Str(ame, "id"); id != "" {
			out["toolCallId"] = id
		}
		if toolName := jsonutil.Str(ame, "toolName"); toolName != "" {
			out["toolName"] = toolName
		}
		if partial, ok := jsonutil.Map(ame["partial"]); ok {
			if blocks, ok := partial["content"].([]any); ok && contentIndex >= 0 && contentIndex < len(blocks) {
				if block, ok := blocks[contentIndex].(map[string]any); ok && jsonutil.Str(block, "type") == "toolCall" {
					if id := jsonutil.Str(block, "id"); id != "" {
						out["toolCallId"] = id
					}
					if name := jsonutil.Str(block, "name"); name != "" {
						out["toolName"] = name
					}
					if args, ok := block["arguments"]; ok && args != nil {
						if _, isObj := args.(map[string]any); isObj {
							if encoded, err := json.Marshal(args); err == nil {
								out["content"] = map[string]any{"type": contentType, "text": string(encoded)}
							}
						}
					}
				}
			}
		}
	}
	return out
}

func stringSlice(value any) []string {
	items, ok := value.([]any)
	if !ok {
		if list, ok := value.([]string); ok {
			return append([]string{}, list...)
		}
		return []string{}
	}
	out := make([]string, 0, len(items))
	for _, raw := range items {
		if s, ok := raw.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func (b *EventBuffer) bufferIfReplayableLocked(event any) {
	eventType := eventTypeOf(event)
	switch eventType {
	case "message_update", "tool_execution_update", "bash_execution_update", "presentation_update":
		return
	}
	b.pushToBuffer(event)
}

func (b *EventBuffer) pushToBuffer(event any) {
	cursor, ok := cursorOf(event)
	if !ok {
		return
	}
	b.pushBufferEntry(BufferEntry{Cursor: cursor, Event: event})
}

func (b *EventBuffer) pushBufferEntry(entry BufferEntry) {
	b.hasBufferedEvent = true
	b.buffer[b.tail] = entry
	b.tail = (b.tail + 1) % b.capacity
	if b.count < b.capacity {
		b.count++
	} else {
		b.head = (b.head + 1) % b.capacity
	}
}

func eventTypeOf(event any) string {
	switch e := event.(type) {
	case map[string]any:
		return jsonutil.Str(e, "type")
	case interface{ EventType() string }:
		return e.EventType()
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal(encoded, &m); err != nil {
		return ""
	}
	return jsonutil.Str(m, "type")
}

func cursorOf(event any) (int64, bool) {
	switch e := event.(type) {
	case map[string]any:
		c, ok := jsonutil.Number(e["cursor"])
		if !ok {
			return 0, false
		}
		return int64(c), true
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		return 0, false
	}
	var m map[string]any
	if err := json.Unmarshal(encoded, &m); err != nil {
		return 0, false
	}
	if c, ok := jsonutil.Number(m["cursor"]); ok {
		return int64(c), true
	}
	return 0, false
}

// ReplayFor replays events after fromCursor when replayID matches this buffer.
// Returns (events, valid); valid is false when a full resync is required.
func (b *EventBuffer) ReplayFor(fromCursor int64, replayID string) ([]any, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if replayID == "" || replayID != b.ReplayID {
		return nil, false
	}
	return b.replayLocked(fromCursor, nil)
}

// Replay replays events after fromCursor regardless of replay id.
func (b *EventBuffer) Replay(fromCursor int64, project func(any) any) ([]any, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.replayLocked(fromCursor, project)
}

func (b *EventBuffer) replayLocked(fromCursor int64, project func(any) any) ([]any, bool) {
	if fromCursor < b.baseCursor || fromCursor < b.replayFloor || fromCursor > b.cursor {
		return nil, false
	}
	if fromCursor == b.cursor {
		return []any{}, true
	}
	if b.count == 0 {
		return []any{}, !b.hasBufferedEvent
	}
	oldest := b.buffer[b.head]
	if fromCursor < oldest.Cursor-1 {
		return nil, false
	}
	events := make([]any, 0)
	bytes := 0
	idx := b.head
	for i := 0; i < b.count; i++ {
		entry := b.buffer[idx]
		if entry.Event != nil && entry.Cursor > fromCursor {
			event := entry.Event
			if project != nil {
				event = project(event)
			}
			if project != nil && event == entry.Event {
				if entry.byteLen == 0 {
					entry.byteLen = jsonLen(event) + 1
					b.buffer[idx] = entry
				}
				bytes += entry.byteLen
			} else {
				bytes += jsonLen(event) + 1
			}
			if bytes > MaxReplayBytes {
				return nil, false
			}
			events = append(events, event)
		}
		idx = (idx + 1) % b.capacity
	}
	return events, true
}

func jsonLen(v any) int {
	encoded, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(encoded)
}
