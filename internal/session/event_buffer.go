package session

import (
	"encoding/json"
	"math"
	"strings"
	"sync"
	"time"

	"pimote/internal/jsonutil"
	"pimote/internal/mapping"
	"pimote/internal/protocol"
)

// EventBuffer mirrors Pimote's EventBuffer: mapped events are forwarded live and
// non-streaming events are retained for cursor replay.
type EventBuffer struct {
	replayID             string
	capacity             int
	buffer               []bufferEntry
	head, tail           int
	count                int
	hasBuffered          bool
	cursor               int64
	replayFloor          int64
	baseCursor           int64
	pendingEcho          string
	hasPending           bool
	metaSent             bool
	latestChat           *protocol.SessionChatEvent
	latestChatByteLength int
	lastUpdateU          *protocol.Usage
	mapper               *mapping.Mapper
	visible              VisibleFunc
	getEntryIDs          func() []string
	getMeta              func() *protocol.SessionMeta
	mu                   sync.Mutex
}

type bufferEntry struct {
	cursor int64
	event  any
	bytes  int
}

const (
	maxReplayCursorAdvance = int64(1) << 40
	minCursorHeadroom      = int64(1) << 32
	maxReplayBytes         = 255 * 1024
)

// NewEventBuffer creates a replay buffer.
func NewEventBuffer(capacity int, mapper *mapping.Mapper, visible VisibleFunc, getEntryIDs func() []string, getMeta func() *protocol.SessionMeta) *EventBuffer {
	if capacity <= 0 {
		capacity = 1000
	}
	return &EventBuffer{
		replayID:    NewSessionID(),
		capacity:    capacity,
		buffer:      make([]bufferEntry, capacity),
		mapper:      mapper,
		visible:     visible,
		getEntryIDs: getEntryIDs,
		getMeta:     getMeta,
	}
}

// ReplayID identifies this buffer instance.
func (b *EventBuffer) ReplayID() string { return b.replayID }

// CurrentCursor returns the latest replayable cursor.
func (b *EventBuffer) CurrentCursor() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cursor
}

// ExpectPromptEcho stamps the next user message_start/message_end.
func (b *EventBuffer) ExpectPromptEcho(clientMessageID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if clientMessageID == "" {
		b.hasPending = false
		b.pendingEcho = ""
		return
	}
	b.pendingEcho = clientMessageID
	b.hasPending = true
}

// InvalidateReplay advances cursor and floor after a session reset.
func (b *EventBuffer) InvalidateReplay() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cursor++
	b.replayFloor = b.cursor
}

// EnsureReplayCursorAtLeast advances the cursor for snapshot compatibility.
func (b *EventBuffer) EnsureReplayCursorAtLeast(cursor int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if cursor < 0 || math.MaxInt64-cursor < 0 || cursor > math.MaxInt64-minCursorHeadroom {
		return false
	}
	if cursor-b.cursor > maxReplayCursorAdvance {
		return false
	}
	if cursor > b.cursor {
		b.cursor = cursor
		b.replayFloor = cursor
	}
	return true
}

func nowISO() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
}

func sameUsage(a, b *protocol.Usage) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Input != b.Input || a.Output != b.Output || a.CacheRead != b.CacheRead ||
		a.CacheWrite != b.CacheWrite || a.TotalTokens != b.TotalTokens ||
		a.Cost.Input != b.Cost.Input || a.Cost.Output != b.Cost.Output ||
		a.Cost.CacheRead != b.Cost.CacheRead || a.Cost.CacheWrite != b.Cost.CacheWrite ||
		a.Cost.Total != b.Cost.Total {
		return false
	}
	if (a.CacheWrite1h == nil) != (b.CacheWrite1h == nil) {
		return false
	}
	if a.CacheWrite1h != nil && *a.CacheWrite1h != *b.CacheWrite1h {
		return false
	}
	if (a.Reasoning == nil) != (b.Reasoning == nil) {
		return false
	}
	if a.Reasoning != nil && *a.Reasoning != *b.Reasoning {
		return false
	}
	return true
}

// OnEvent maps one pi RPC session event, emits it live, and buffers it when replayable.
func (b *EventBuffer) OnEvent(record map[string]any, sessionID string, sendLive func(any)) {
	typ := jsonutil.Str(record, "type")
	streaming := typ == "message_update" || typ == "tool_execution_update" || typ == "bash_execution_update" || typ == "presentation_update"
	b.mu.Lock()
	if typ != "bash_execution_update" {
		b.cursor++
	}
	cursor := b.cursor
	ev := b.mapEventLocked(record, typ, sessionID, cursor, streaming)
	if ev == nil {
		b.mu.Unlock()
		return
	}
	if sendLive != nil {
		sendLive(ev)
	}
	if !streaming && replayableEvent(ev) {
		if b.containsCursorLocked(cursor) {
			b.pushLocked(cursor, ev)
		}
	}
	b.mu.Unlock()
}

func replayableEvent(ev any) bool {
	switch e := ev.(type) {
	case protocol.MessageUpdateEvent, protocol.ToolExecutionUpdateEvent,
		protocol.BashExecutionUpdateEvent, protocol.QueuedDraftsRestoredEvent,
		protocol.ExtensionUIRequestEvent, protocol.ExtensionUIResolvedEvent:
		return false
	case *protocol.MessageUpdateEvent, *protocol.ToolExecutionUpdateEvent,
		*protocol.BashExecutionUpdateEvent, *protocol.QueuedDraftsRestoredEvent,
		*protocol.ExtensionUIRequestEvent, *protocol.ExtensionUIResolvedEvent:
		return false
	default:
		_ = e
	}
	return true
}

func (b *EventBuffer) containsCursorLocked(cursor int64) bool {
	if cursor == 0 {
		return false
	}
	return true
}

func (b *EventBuffer) pushLocked(cursor int64, ev any) {
	b.hasBuffered = true
	b.buffer[b.tail] = bufferEntry{cursor: cursor, event: ev}
	b.tail = (b.tail + 1) % b.capacity
	if b.count < b.capacity {
		b.count++
	} else {
		b.head = (b.head + 1) % b.capacity
	}
}

func (b *EventBuffer) PublishSessionMeta(sessionID string, sendLive func(any)) {
	b.mu.Lock()
	meta := (*protocol.SessionMeta)(nil)
	if b.getMeta != nil {
		meta = b.getMeta()
	}
	if meta == nil {
		b.mu.Unlock()
		return
	}
	b.cursor++
	cursor := b.cursor
	ev := &protocol.SessionMetaUpdatedEvent{
		Type: "session_meta_updated", SessionID: sessionID, Cursor: cursor,
		Timestamp: nowISO(), Meta: *meta,
	}
	b.pushLocked(cursor, ev)
	b.mu.Unlock()
	if sendLive != nil {
		sendLive(ev)
	}
}

func (b *EventBuffer) PublishSessionChat(sessionID string, chat protocol.SessionChatSnapshot, sendLive func(any)) {
	b.mu.Lock()
	b.cursor++
	ev := &protocol.SessionChatEvent{
		Type: "session_chat", SessionID: sessionID, Cursor: b.cursor, Timestamp: nowISO(), Chat: chat,
	}
	b.latestChat = ev
	b.latestChatByteLength = 0
	b.pushLocked(b.cursor, nil)
	b.mu.Unlock()
	if sendLive != nil {
		sendLive(ev)
	}
}

func (b *EventBuffer) PublishChatMessage(sessionID string, message protocol.AgentMessage, clientMessageID string, sendLive func(any)) {
	b.mu.Lock()
	b.cursor++
	ev := &protocol.MessageEndEvent{
		Type: "message_end", SessionID: sessionID, Cursor: b.cursor,
		Timestamp: nowISO(), Message: message, ClientMessageID: clientMessageID,
	}
	b.pushLocked(b.cursor, ev)
	b.mu.Unlock()
	if sendLive != nil {
		sendLive(ev)
	}
}

func tailRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[len(r)-max:])
}

func (b *EventBuffer) mapEventLocked(record map[string]any, typ, sessionID string, cursor int64, streaming bool) any {
	baseTS := nowISO()
	switch typ {
	case "agent_start":
		b.metaSent = false
		b.lastUpdateU = nil
		return &protocol.AgentStartEvent{Type: "agent_start", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS}
	case "agent_end":
		willRetry := jsonutil.Bool(record, "willRetry")
		ev := &protocol.AgentEndEvent{Type: "agent_end", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS, WillRetry: willRetry}
		if willRetry {
			return ev
		}
		if b.getEntryIDs != nil {
			ev.MessageEntryIDs = b.getEntryIDs()
		}
		if leaf, ok := record["_leafId"].(string); ok && leaf != "" {
			ev.LeafID = &leaf
		}
		return ev
	case "turn_start":
		return &protocol.TurnStartEvent{Type: "turn_start", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS}
	case "turn_end":
		var meta *protocol.SessionMeta
		if b.getMeta != nil {
			meta = b.getMeta()
		}
		b.metaSent = meta != nil
		return &protocol.TurnEndEvent{Type: "turn_end", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS, Meta: meta}
	case "message_start":
		b.lastUpdateU = nil
		msg, _ := jsonutil.Map(record["message"])
		role := jsonutil.Str(msg, "role")
		ev := &protocol.MessageStartEvent{Type: "message_start", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS, Role: role}
		if role == "assistant" {
			ev.Usage = mapping.MapAgentMessageUsage(msg)
		}
		if role == "custom" {
			ev.CustomType = jsonutil.Str(msg, "customType")
			if d := jsonutil.BoolPtr(msg, "display"); d != nil {
				ev.Display = d
			}
		}
		if role == "user" && b.hasPending {
			ev.ClientMessageID = b.pendingEcho
		}
		return ev
	case "message_update":
		ame, _ := jsonutil.Map(record["assistantMessageEvent"])
		contentIndex := jsonutil.Int(ame, "contentIndex", 0)
		ameType := jsonutil.Str(ame, "type")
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
		ev := &protocol.MessageUpdateEvent{
			Type: "message_update", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			ContentIndex: contentIndex, Subtype: subtype,
			Content: protocol.MessageUpdateContent{Type: contentType, Text: delta},
		}
		msg, _ := jsonutil.Map(record["message"])
		var usage *protocol.Usage
		if msg != nil {
			usage = mapping.MapAgentMessageUsage(msg)
		}
		if usage == nil {
			if partial, ok := jsonutil.Map(ame["partial"]); ok {
				usage = mapping.MapAgentMessageUsage(partial)
			}
		}
		if usage != nil && !sameUsage(usage, b.lastUpdateU) {
			ev.Usage = usage
			b.lastUpdateU = usage
		}
		if contentType == "tool_call" && subtype == "start" {
			ev.ToolCallID = jsonutil.Str(ame, "id")
			ev.ToolName = jsonutil.Str(ame, "toolName")
			if partial, ok := jsonutil.Map(ame["partial"]); ok {
				if blocks, ok := jsonutil.Slice(partial["content"]); ok && contentIndex >= 0 && contentIndex < len(blocks) {
					if block, ok := jsonutil.Map(blocks[contentIndex]); ok && jsonutil.Str(block, "type") == "toolCall" {
						if ev.ToolCallID == "" {
							ev.ToolCallID = jsonutil.Str(block, "id")
						}
						if ev.ToolName == "" {
							ev.ToolName = jsonutil.Str(block, "name")
						}
						if args, ok := jsonutil.Map(block["arguments"]); ok {
							if raw, err := json.Marshal(args); err == nil {
								ev.Content.Text = string(raw)
							}
						}
					}
				}
			}
		}
		return ev
	case "message_end":
		b.lastUpdateU = nil
		hasMsg := false
		var rawMsg map[string]any
		if m, ok := jsonutil.Map(record["message"]); ok {
			rawMsg = m
			hasMsg = true
		}
		clientMessageID := ""
		if hasMsg && jsonutil.Str(rawMsg, "role") == "user" && b.hasPending {
			clientMessageID = b.pendingEcho
			b.pendingEcho = ""
			b.hasPending = false
		}
		var mapped protocol.AgentMessage
		if hasMsg {
			mapped = b.mapper.MapAgentMessage(rawMsg)
		} else {
			mapped = protocol.AgentMessage{Role: "assistant", Content: []protocol.MessageContent{}}
		}
		if entryID := jsonutil.Str(record, "_entryId"); entryID != "" {
			mapped.EntryID = entryID
		}
		return &protocol.MessageEndEvent{
			Type: "message_end", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			Message: mapped, ClientMessageID: clientMessageID,
		}
	case "tool_execution_start":
		return &protocol.ToolExecutionStartEvent{
			Type: "tool_execution_start", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			ToolName: jsonutil.Str(record, "toolName"), ToolCallID: jsonutil.Str(record, "toolCallId"),
			Args: record["args"],
		}
	case "tool_execution_update":
		ev := &protocol.ToolExecutionUpdateEvent{
			Type: "tool_execution_update", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			ToolCallID: jsonutil.Str(record, "toolCallId"),
		}
		if partial, ok := record["partialResult"]; ok {
			if s, ok := partial.(string); ok {
				ev.Content = s
				return ev
			}
			ev.Content = tailRunes(mapping.ToolOutputText(partial), 64*1024)
		}
		ev.Replace = true
		return ev
	case "tool_execution_end":
		ev := &protocol.ToolExecutionEndEvent{
			Type: "tool_execution_end", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			ToolCallID: jsonutil.Str(record, "toolCallId"),
			Result:     b.mapper.LimitToolExecutionResultImages(record["result"]),
			IsError:    jsonutil.Bool(record, "isError"),
		}
		if v, ok := jsonutil.Number(record["durationMs"]); ok {
			d := v
			ev.DurationMs = &d
		}
		return ev
	case "compaction_start":
		return &protocol.AutoCompactionStartEvent{
			Type: "auto_compaction_start", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			Reason: jsonutil.Str(record, "reason"),
		}
	case "compaction_end":
		var meta *protocol.SessionMeta
		if b.getMeta != nil {
			meta = b.getMeta()
		}
		ev := &protocol.AutoCompactionEndEvent{
			Type: "auto_compaction_end", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			Result: record["result"], Aborted: jsonutil.Bool(record, "aborted"),
			WillRetry: jsonutil.Bool(record, "willRetry"), ErrorMessage: jsonutil.Str(record, "errorMessage"),
		}
		if meta != nil {
			ev.Meta = meta
		}
		return ev
	case "auto_retry_start":
		return &protocol.AutoRetryStartEvent{
			Type: "auto_retry_start", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			Attempt: jsonutil.Int(record, "attempt", 0), MaxAttempts: jsonutil.Int(record, "maxAttempts", 0),
			DelayMs: jsonutil.Int(record, "delayMs", 0), ErrorMessage: jsonutil.Str(record, "errorMessage"),
		}
	case "auto_retry_end":
		return &protocol.AutoRetryEndEvent{
			Type: "auto_retry_end", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			Success: jsonutil.Bool(record, "success"), Attempt: jsonutil.Int(record, "attempt", 0),
			FinalError: jsonutil.Str(record, "finalError"),
		}
	case "tree_navigation_start":
		return &protocol.TreeNavigationStartEvent{
			Type: "tree_navigation_start", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			TargetID: jsonutil.Str(record, "targetId"), Summarizing: jsonutil.Bool(record, "summarizing"),
		}
	case "tree_navigation_end":
		return &protocol.TreeNavigationEndEvent{Type: "tree_navigation_end", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS}
	case "agent_settled":
		b.hasPending = false
		b.pendingEcho = ""
		b.lastUpdateU = nil
		aborted := jsonutil.Bool(record, "aborted")
		var meta *protocol.SessionMeta
		if (aborted || !b.metaSent) && b.getMeta != nil {
			meta = b.getMeta()
		}
		b.metaSent = false
		ev := &protocol.AgentSettledEvent{Type: "agent_settled", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS, Aborted: aborted, Meta: meta}
		return ev
	case "entry_appended":
		entry, ok := jsonutil.Map(record["entry"])
		if !ok || jsonutil.Str(entry, "type") != "custom" {
			return nil
		}
		if b.visible == nil || !b.visible(jsonutil.Str(entry, "customType")) {
			return nil
		}
		return &protocol.CustomEntryEvent{
			Type: "custom_entry", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			Message: b.mapper.MapCustomEntry(entry),
		}
	case "queue_update":
		steering := stringArray(record["steering"])
		followUp := stringArray(record["followUp"])
		return &protocol.QueueUpdateEvent{Type: "queue_update", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS, Steering: steering, FollowUp: followUp}
	case "bash_execution_update":
		return &protocol.BashExecutionUpdateEvent{
			Type: "bash_execution_update", SessionID: sessionID, Timestamp: baseTS,
			ID: jsonutil.Str(record, "id"), Delta: jsonutil.Str(record, "delta"),
		}
	case "extension_error":
		return &protocol.ExtensionErrorEvent{
			Type: "extension_error", SessionID: sessionID, Cursor: cursor, Timestamp: baseTS,
			Error: jsonutil.Str(record, "error"), ExtensionName: jsonutil.Str(record, "extensionPath"),
		}
	case "message_persisted", "queued_user_message_taken", "session_info_changed",
		"thinking_level_changed", "summarization_retry_scheduled",
		"summarization_retry_attempt_start", "summarization_retry_finished":
		return nil
	default:
		_ = streaming
		return nil
	}
}

func stringArray(v any) []string {
	items, ok := jsonutil.Slice(v)
	if !ok {
		if s, ok := v.(string); ok {
			return []string{s}
		}
		return []string{}
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		switch t := item.(type) {
		case string:
			out = append(out, t)
		case map[string]any:
			if c := jsonutil.Str(t, "content"); c != "" {
				out = append(out, c)
			} else if c := mapping.ToolOutputText(t["content"]); c != "" {
				out = append(out, c)
			} else if text, ok := jsonutil.String(t, "text"); ok {
				out = append(out, text)
			}
		default:
			if s, ok := item.(interface{ String() string }); ok {
				out = append(out, s.String())
			}
		}
	}
	return out
}

// ReplayFor replays events for a cursor when replayId matches this buffer.
func (b *EventBuffer) ReplayFor(fromCursor int64, replayID string, project func(any) any) []any {
	if replayID != b.replayID {
		return nil
	}
	return b.Replay(fromCursor, project)
}

// Replay returns buffered events after fromCursor, or nil when a full resync is needed.
func (b *EventBuffer) Replay(fromCursor int64, project func(any) any) []any {
	b.mu.Lock()
	defer b.mu.Unlock()
	if fromCursor < b.baseCursor || fromCursor < b.replayFloor || fromCursor > b.cursor {
		return nil
	}
	if fromCursor == b.cursor {
		return []any{}
	}
	if b.count == 0 {
		if b.hasBuffered {
			return nil
		}
		return []any{}
	}
	oldest := b.buffer[b.head]
	if fromCursor < oldest.cursor-1 {
		return nil
	}
	events := make([]any, 0, b.count)
	bytes := 0
	idx := b.head
	for i := 0; i < b.count; i++ {
		entry := b.buffer[idx]
		if entry.cursor > fromCursor {
			if entry.event != nil {
				ev := entry.event
				if project != nil {
					ev = project(ev)
				}
				if ev == nil {
					idx = (idx + 1) % b.capacity
					continue
				}
				size := entry.bytes
				if size == 0 || project != nil {
					raw, _ := json.Marshal(ev)
					size = len(raw) + 1
				}
				bytes += size
				if bytes > maxReplayBytes {
					return nil
				}
				events = append(events, ev)
			} else if b.latestChat != nil && entry.cursor == b.latestChat.Cursor {
				if b.latestChatByteLength == 0 {
					raw, _ := json.Marshal(b.latestChat)
					b.latestChatByteLength = len(raw) + 1
				}
				bytes += b.latestChatByteLength
				if bytes > maxReplayBytes {
					return nil
				}
				events = append(events, b.latestChat)
			}
		}
		idx = (idx + 1) % b.capacity
	}
	return events
}
