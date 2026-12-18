package session

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"pimote/internal/config"
	"pimote/internal/jsonutil"
	"pimote/internal/pi"
	"pimote/internal/store"
)

// ExpectPromptEcho associates the next user message echo with a client id.
func (s *Slot) ExpectPromptEcho(clientMessageID string) {
	if s.eventBuffer != nil {
		s.eventBuffer.ExpectPromptEcho(clientMessageID)
	}
}

// InvalidateReplay clears the replay buffer after a session replacement.
func (s *Slot) InvalidateReplay() {
	if s.eventBuffer != nil {
		s.eventBuffer.InvalidateReplay()
	}
}

// ReplayID returns the current replay buffer identity.
func (s *Slot) ReplayID() string {
	if s.eventBuffer == nil {
		return ""
	}
	return s.eventBuffer.ReplayID()
}

// Cursor returns the current event buffer cursor.
func (s *Slot) Cursor() int64 {
	if s.eventBuffer == nil {
		return 0
	}
	return s.eventBuffer.CurrentCursor()
}

// ResetSession starts a fresh session in the same slot workspace.
func (s *Slot) ResetSession(ctx context.Context) (bool, error) {
	client := s.Client()
	if client == nil {
		return false, errors.New("session is not running")
	}
	res, err := client.NewSession(ctx)
	if err != nil {
		return false, err
	}
	if res.Cancelled {
		return true, nil
	}
	stateCtx, cancel := context.WithTimeout(ctx, 10_000_000_000)
	defer cancel()
	_ = s.RefreshState(stateCtx)
	s.SetTreeNavigation(false, false)
	s.RefreshInternal(stateCtx)
	s.InvalidateReplay()
	s.scheduleRefresh()
	return false, nil
}

// ForkSession creates a branched copy of source at entryID and opens it.
func (m *Manager) ForkSession(ctx context.Context, source *Slot, entryID, workspacePath string) (*OpenResult, error) {
	if source == nil {
		return nil, errors.New("Session is not open")
	}
	st := source.State()
	if st.IsCompacting || st.IsNavigatingTree {
		return nil, errors.New("Wait for compaction or tree navigation to finish before forking.")
	}
	if workspacePath == "" {
		workspacePath = source.WorkspacePath()
	}
	idx, err := source.LoadIndex()
	if err != nil {
		return nil, err
	}
	entry, ok := idx.ByID[entryID]
	validEntry := false
	var role string
	var selectedText *string
	if ok && jsonutil.Str(entry, "type") == "message" {
		msg, _ := jsonutil.Map(entry["message"])
		role = jsonutil.Str(msg, "role")
		if role == "user" || role == "assistant" {
			validEntry = true
			if role == "user" {
				text := selectedUserText(msg["content"])
				selectedText = &text
			}
		}
	}
	if !validEntry {
		return nil, errors.New("Select a saved user or assistant message to fork.")
	}
	resolvedWS, err := ResolveWorkspacePath(workspacePath)
	if err != nil {
		return nil, err
	}
	leafID, err := idx.ForkLeaf(entryID)
	if err != nil {
		return nil, err
	}
	prevFile := source.SessionFile()
	sessionDir := store.SessionDirFor(config.AgentDir(), resolvedWS)
	var newFile string
	if leafID == "" {
		newFile, _, err = CreateFreshSession(sessionDir, resolvedWS, prevFile)
		if err != nil {
			return nil, err
		}
	} else {
		if strings.TrimSpace(prevFile) == "" {
			return nil, errors.New("The source session has not been saved yet.")
		}
		if _, statErr := os.Stat(prevFile); statErr != nil {
			return nil, errors.New("The source session has not been saved yet.")
		}
		newFile, _, err = idx.CreateBranchedSession(leafID, sessionDir, resolvedWS, prevFile)
		if err != nil {
			return nil, err
		}
	}
	// Register the branched session record immediately so listings include it.
	_ = m.storeRef.RecordForPath(filepath.Clean(newFile))
	res, err := m.OpenSession(ctx, resolvedWS, OpenOptions{SessionFile: newFile})
	if err != nil {
		return nil, err
	}
	res.SelectedText = selectedText
	return res, nil
}

func selectedUserText(content any) string {
	if s, ok := content.(string); ok {
		return s
	}
	parts, ok := jsonutil.Slice(content)
	if !ok {
		return ""
	}
	var b strings.Builder
	for _, raw := range parts {
		if part, ok := jsonutil.Map(raw); ok && jsonutil.Str(part, "type") == "text" {
			b.WriteString(jsonutil.Str(part, "text"))
		}
	}
	return b.String()
}

// AttachSimple registers an observer without a restore handshake. Used after a
// new session is created because the caller returns an initial snapshot in the
// open_session response.
func (s *Slot) AttachSimple(clientID, username string, sendRaw func(any) bool, windowed bool) *Observer {
	obs := &Observer{
		ClientID: clientID,
		Username: username,
		Windowed: windowed,
		Attached: true,
		SendRaw:  sendRaw,
	}
	s.observersMu.Lock()
	if existing, ok := s.observers[clientID]; ok {
		existing.Attached = false
	}
	s.observers[clientID] = obs
	s.observersMu.Unlock()
	s.ReplayPendingUI(obs)
	s.RestoreQueuedDrafts(clientID)
	s.emitStateChanged()
	return obs
}

// Stats returns the last fetched session stats.
func (s *Slot) Stats() pi.SessionStats {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.stats
}
