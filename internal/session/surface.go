package session

import (
	"errors"
	"strings"

	"pimote/internal/protocol"
	"pimote/internal/transcript"
)

// HistoryFor builds a transcript history projection over a loaded index.
func (s *Slot) HistoryFor(idx *Index) *History {
	return NewHistory(idx, HiddenCustomEntries, s.manager.mapper)
}

func (s *Slot) projectedContextEntries(idx *Index) []Entry {
	if idx == nil {
		return nil
	}
	branch := idx.BranchPath("")
	entries := idx.ContextEntries("")
	if len(entries) == 0 {
		return entries
	}
	return ProjectChatEntries(entries, branch)
}

// ReadMessages maps the current branch context entries to wire messages.
func (s *Slot) ReadMessages() []protocol.AgentMessage {
	idx, err := s.LoadIndex()
	if err != nil {
		return []protocol.AgentMessage{}
	}
	return s.manager.mapper.MapContextEntries(s.projectedContextEntries(idx), HiddenCustomEntries)
}

func (s *Slot) SnapshotWith(idx *Index) *protocol.FullResyncEvent {
	state := s.State()
	pending := s.pendingSteering()
	var messages []protocol.AgentMessage
	if idx != nil {
		messages = s.manager.mapper.MapContextEntries(s.projectedContextEntries(idx), HiddenCustomEntries)
	}
	if messages == nil {
		messages = []protocol.AgentMessage{}
	}
	branchIDs := make([]string, 0)
	if idx != nil {
		for _, entry := range idx.BranchPath("") {
			if id, _ := entry["id"].(string); id != "" {
				branchIDs = append(branchIDs, id)
			}
		}
	}
	running, streaming := s.runningToolSnapshot()
	var chat *protocol.SessionChatSnapshot
	if s.chat != nil {
		snap := s.chat.Snapshot()
		chat = &snap
	}
	ev := &protocol.FullResyncEvent{
		Type: "full_resync", SessionID: s.id,
		Cursor: s.eventBuffer.CurrentCursor(), ReplayID: s.eventBuffer.ReplayID(),
		PendingSteeringMessages: pending,
		Chat:                    chat,
		State:                   state,
		Messages:                messages,
		BranchEntryIDs:          branchIDs,
		StreamingMessage:        streaming,
		RunningToolCallIDs:      running,
	}
	return ev
}

// Snapshot returns the current full snapshot.
func (s *Slot) Snapshot() *protocol.FullResyncEvent {
	idx, _ := s.LoadIndex()
	return s.SnapshotWith(idx)
}

func (s *Slot) TranscriptSyncEvent(idx *Index, attachment *protocol.TranscriptAttachment) (*protocol.TranscriptSyncEvent, error) {
	state := s.State()
	cursor := s.eventBuffer.CurrentCursor()
	replayID := s.eventBuffer.ReplayID()
	var leafID *string
	if idx != nil && idx.LeafID != "" {
		id := idx.LeafID
		leafID = &id
	}
	var window *protocol.TranscriptWindow
	if attachment != nil && attachment.Initial != nil {
		hist := s.HistoryFor(idx)
		win, err := hist.Window(*attachment.Initial)
		if err != nil {
			return nil, err
		}
		window = &win
	}
	running, streaming := s.runningToolSnapshot()
	var chat *protocol.SessionChatSnapshot
	if s.chat != nil {
		snap := s.chat.Snapshot()
		chat = &snap
	}
	return &protocol.TranscriptSyncEvent{
		Type: "transcript_sync", SessionID: s.id,
		Cursor: cursor, ReplayID: replayID,
		LeafID:                  leafID,
		Window:                  window,
		PendingSteeringMessages: s.pendingSteering(),
		Chat:                    chat,
		State:                   state,
		StreamingMessage:        streaming,
		RunningToolCallIDs:      running,
	}, nil
}

// Sync builds the reconnect payload according to Pimote's restore semantics.
func (s *Slot) Sync(after *int64, replayID string, attachment *protocol.TranscriptAttachment) (SyncResult, error) {
	if s.Closed() {
		return SyncResult{}, errors.New("session surface is closed")
	}
	idx, err := s.LoadIndex()
	if err != nil {
		return SyncResult{}, err
	}
	state := s.State()
	ephemeral := state.IsStreaming
	hist := s.HistoryFor(idx)
	var events []any
	if after != nil && !ephemeral {
		var project func(any) any
		if attachment != nil {
			project = func(ev any) any { return transcriptEvent(ev, hist) }
		}
		events = s.eventBuffer.ReplayFor(*after, replayID, project)
	}
	if attachment != nil {
		transcriptEv, err := s.TranscriptSyncEvent(idx, attachment)
		if err != nil {
			return SyncResult{}, err
		}
		return SyncResult{
			Cursor:     transcriptEv.Cursor,
			ReplayID:   transcriptEv.ReplayID,
			State:      transcriptEv.State,
			Events:     events,
			Transcript: transcriptEv,
		}, nil
	}
	if events == nil {
		snapshot := s.SnapshotWith(idx)
		return SyncResult{
			Cursor: snapshot.Cursor, ReplayID: snapshot.ReplayID,
			State: snapshot.State, Snapshot: snapshot,
		}, nil
	}
	return SyncResult{
		Cursor: s.eventBuffer.CurrentCursor(), ReplayID: s.eventBuffer.ReplayID(),
		State: state, Events: events,
	}, nil
}

// transcriptEvent projects replay events down to lightweight transcript shapes.
func transcriptEvent(ev any, hist *History) any {
	switch e := ev.(type) {
	case *protocol.AgentEndEvent:
		if e == nil {
			return ev
		}
		cp := *e
		cp.MessageEntryIDs = nil
		return &cp
	case *protocol.ToolExecutionEndEvent:
		if e == nil {
			return ev
		}
		cp := *e
		cp.Result = nil
		return &cp
	case *protocol.MessageEndEvent:
		if e == nil {
			return ev
		}
		id := e.Message.EntryID
		var ref *protocol.TranscriptEntry
		if id != "" {
			ref = hist.Reference(id)
		}
		cp := *e
		cp.Message = transcript.LightMessage(e.Message)
		cp.Entry = ref
		return &cp
	case *protocol.CustomEntryEvent:
		if e == nil {
			return ev
		}
		id := e.Message.EntryID
		var ref *protocol.TranscriptEntry
		if id != "" {
			ref = hist.Reference(id)
		}
		cp := *e
		cp.Message = transcript.LightMessage(e.Message)
		cp.Entry = ref
		return &cp
	default:
		return ev
	}
}

// AttachObserver registers an observer and performs the restore handshake.
func (s *Slot) AttachObserver(clientID, username string, sendRaw func(any) bool, after *int64, replayID string, attachment *protocol.TranscriptAttachment, noCursorMode string) (*Observer, string, error) {
	if noCursorMode == "" {
		noCursorMode = "full_resync_no_cursor"
	}
	windowed := attachment != nil
	obs := &Observer{
		ClientID: clientID,
		Username: username,
		Windowed: windowed,
		Attached: true,
		SendRaw:  sendRaw,
	}
	obs.Gate = NewEventGate(sendRaw, nil)
	s.observersMu.Lock()
	if existing, ok := s.observers[clientID]; ok {
		existing.Attached = false
	}
	s.observers[clientID] = obs
	s.observersMu.Unlock()

	mode, cursor, err := s.SynchronizeObserver(obs, after, replayID, attachment, noCursorMode)
	if err != nil {
		s.observersMu.Lock()
		if cur, ok := s.observers[clientID]; ok && cur == obs {
			delete(s.observers, clientID)
		}
		s.observersMu.Unlock()
		return nil, "", err
	}
	_ = cursor
	s.ReplayPendingUI(obs)
	s.RestoreQueuedDrafts(clientID)
	s.RefreshChatPresence()
	s.emitStateChanged()
	return obs, mode, nil
}

// SynchronizeObserver performs the restore handshake for an attached observer.
func (s *Slot) SynchronizeObserver(obs *Observer, after *int64, replayID string, attachment *protocol.TranscriptAttachment, noCursorMode string) (string, int64, error) {
	if obs.Gate == nil {
		obs.Gate = NewEventGate(obs.SendRaw, nil)
	}
	sync, err := s.Sync(after, replayID, attachment)
	if err != nil {
		return "", 0, err
	}
	mode := "full_resync_cursor_stale"
	if sync.Events != nil {
		mode = "incremental_replay"
	} else if sync.Transcript != nil {
		mode = "transcript_sync"
	} else if after == nil {
		mode = noCursorMode
	}
	return obs.Gate.synchronize(sync, mode, func(sync SyncResult, mode string, project SnapshotProjection) bool {
		return SendSyncPayload(s.id, sync, mode, obs.SendRaw, project)
	})
}

// DetachObserver removes one client observer.
func (s *Slot) DetachObserver(clientID string) {
	s.observersMu.Lock()
	obs, ok := s.observers[clientID]
	if ok {
		delete(s.observers, clientID)
	}
	s.observersMu.Unlock()
	if ok {
		obs.Attached = false
		s.RefreshChatPresence()
		s.emitStateChanged()
	}
}

// ObserverCount returns the number of attached observers.
func (s *Slot) ObserverCount() int {
	s.observersMu.RLock()
	defer s.observersMu.RUnlock()
	return len(s.observers)
}

// Observer returns one observer by client id.
func (s *Slot) Observer(clientID string) *Observer {
	s.observersMu.RLock()
	defer s.observersMu.RUnlock()
	return s.observers[clientID]
}

// Observers returns all attached observers.
func (s *Slot) Observers() []*Observer {
	s.observersMu.RLock()
	defer s.observersMu.RUnlock()
	out := make([]*Observer, 0, len(s.observers))
	for _, o := range s.observers {
		out = append(out, o)
	}
	return out
}

// TranscriptWindow serves get_transcript_window.
func (s *Slot) TranscriptWindow(query protocol.TranscriptQuery) (protocol.TranscriptWindow, error) {
	if s.ObserverCount() == 0 {
		return protocol.TranscriptWindow{}, errors.New("Open the session before reading its transcript")
	}
	idx, err := s.LoadIndex()
	if err != nil {
		return protocol.TranscriptWindow{}, err
	}
	return s.HistoryFor(idx).Window(query)
}

// TranscriptContent serves get_entry_content.
func (s *Slot) TranscriptContent(entryIDs []string, leafID *string) (protocol.TranscriptWindow, error) {
	if s.ObserverCount() == 0 {
		return protocol.TranscriptWindow{}, errors.New("Open the session before reading its transcript")
	}
	idx, err := s.LoadIndex()
	if err != nil {
		return protocol.TranscriptWindow{}, err
	}
	return s.HistoryFor(idx).Content(entryIDs, leafID)
}

func trimSlash(message string) (string, bool) {
	trimmed := strings.TrimSpace(message)
	if !strings.HasPrefix(trimmed, "/") {
		return "", false
	}
	token := strings.Fields(trimmed)
	if len(token) == 0 {
		return "", false
	}
	return strings.ToLower(strings.TrimPrefix(token[0], "/")), true
}
