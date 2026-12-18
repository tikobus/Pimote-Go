package session

import (
	"reflect"
	"sync"

	"pimote/internal/protocol"
)

// SyncResult is the outcome of Slot.Sync: either buffered events, a full
// snapshot, or a windowed transcript sync.
type SyncResult struct {
	Cursor     int64
	ReplayID   string
	State      protocol.SessionState
	Snapshot   *protocol.FullResyncEvent
	Events     []any
	Transcript *protocol.TranscriptSyncEvent
}

type gateCoverage struct {
	cursor      int64
	snapshot    bool
	runningIDs  []string
	replayedSet map[int64]bool
}

// EventGate buffers live surface events during a resync handshake and drops
// events already covered by the delivered baseline.
type EventGate struct {
	mu       sync.Mutex
	pending  []any
	ready    bool
	forward  func(any) bool
	project  SnapshotProjection
	coverage *gateCoverage
}

func NewEventGate(forward func(any) bool, project SnapshotProjection) *EventGate {
	return &EventGate{forward: forward, project: project}
}

func eventType(ev any) string {
	v := reflect.ValueOf(ev)
	if v.Kind() == reflect.Ptr && !v.IsNil() {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return ""
	}
	f := v.FieldByName("Type")
	if f.IsValid() && f.Kind() == reflect.String {
		return f.String()
	}
	return ""
}

func eventCursorValue(ev any) (int64, bool) {
	v := reflect.ValueOf(ev)
	if v.Kind() == reflect.Ptr && !v.IsNil() {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return 0, false
	}
	f := v.FieldByName("Cursor")
	if !f.IsValid() {
		return 0, false
	}
	switch f.Kind() {
	case reflect.Int64, reflect.Int, reflect.Int32:
		return f.Int(), true
	}
	return 0, false
}

func eventStringValue(ev any, name string) string {
	v := reflect.ValueOf(ev)
	if v.Kind() == reflect.Ptr && !v.IsNil() {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return ""
	}
	f := v.FieldByName(name)
	if f.IsValid() && f.Kind() == reflect.String {
		return f.String()
	}
	return ""
}

// Send delivers an event live or buffers it until the gate is ready.
func (g *EventGate) Send(ev any) bool {
	g.mu.Lock()
	if !g.ready {
		if eventType(ev) == "queued_drafts_restored" {
			g.mu.Unlock()
			return false
		}
		g.pending = append(g.pending, ev)
		g.mu.Unlock()
		return true
	}
	if g.coveredBySync(ev) {
		g.mu.Unlock()
		return true
	}
	g.mu.Unlock()
	return g.forward(ev)
}

func (g *EventGate) coveredBySync(ev any) bool {
	c := g.coverage
	if c == nil {
		return false
	}
	cursor, ok := eventCursorValue(ev)
	if !ok || cursor > c.cursor {
		return false
	}
	typ := eventType(ev)
	if c.snapshot {
		if typ == "extension_error" {
			return false
		}
		if typ == "tool_execution_update" {
			id := eventStringValue(ev, "ToolCallID")
			for _, running := range c.runningIDs {
				if running == id {
					return false
				}
			}
		}
		return true
	}
	return c.replayedSet[cursor] || typ == "message_update" || typ == "session_chat"
}

// synchronize delivers the restore handshake and switches the gate to live
// forwarding. sendSync must write the restore frames directly to the socket.
func (g *EventGate) synchronize(sync SyncResult, mode string, sendSync func(SyncResult, string, SnapshotProjection) bool) (string, int64, error) {
	if !sendSync(sync, mode, g.project) {
		return "", 0, errWebSocketDelivery
	}
	baseline := sync.Snapshot
	if baseline == nil && sync.Transcript != nil {
		baseline = &protocol.FullResyncEvent{RunningToolCallIDs: sync.Transcript.RunningToolCallIDs}
	}
	replayed := map[int64]bool{}
	for _, ev := range sync.Events {
		if cursor, ok := eventCursorValue(ev); ok {
			replayed[cursor] = true
		}
	}
	var running []string
	if baseline != nil {
		running = append([]string(nil), baseline.RunningToolCallIDs...)
	}
	g.mu.Lock()
	g.coverage = &gateCoverage{
		cursor:      sync.Cursor,
		snapshot:    sync.Events == nil,
		runningIDs:  running,
		replayedSet: replayed,
	}
	g.ready = true
	pending := g.pending
	g.pending = nil
	g.mu.Unlock()

	for _, ev := range pending {
		typ := eventType(ev)
		if typ == "session_settings_changed" {
			continue
		}
		if baseline != nil && typ == "presentation_update" {
			continue
		}
		g.Send(ev)
	}
	return mode, sync.Cursor, nil
}

// Flush releases buffered events without coverage filtering (used on rollback).
func (g *EventGate) Flush() {
	g.mu.Lock()
	g.ready = true
	pending := g.pending
	g.pending = nil
	g.mu.Unlock()
	for _, ev := range pending {
		g.forward(ev)
	}
}

// SendSyncPayload writes the restore frame sequence to a send callback.
func SendSyncPayload(sessionID string, sync SyncResult, mode string, send func(any) bool, project SnapshotProjection) bool {
	if !send(&protocol.SessionRestoreEvent{Type: "session_restore", SessionID: sessionID, Mode: mode, Status: "started"}) {
		return false
	}
	if sync.Snapshot != nil {
		snapshot := *sync.Snapshot
		snapshot.Type = "full_resync"
		snapshot.SessionID = sessionID
		if !SendFullResync(&snapshot, send, project) {
			return false
		}
	}
	if sync.Events != nil {
		events := sync.Events
		if events == nil {
			events = []any{}
		}
		if !send(&protocol.BufferedEventsEvent{Type: "buffered_events", SessionID: sessionID, Events: events}) {
			return false
		}
	}
	if sync.Transcript != nil {
		if !send(sync.Transcript) {
			return false
		}
	}
	cursor := sync.Cursor
	if !send(&protocol.ConnectionRestoredEvent{
		Type: "connection_restored", SessionID: sessionID, Cursor: &cursor,
		ReplayID: sync.ReplayID, State: &sync.State,
	}) {
		return false
	}
	return send(&protocol.SessionRestoreEvent{Type: "session_restore", SessionID: sessionID, Mode: mode, Status: "completed"})
}
