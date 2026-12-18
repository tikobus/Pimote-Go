package session

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"pimote/internal/jsonutil"
	"pimote/internal/mapping"
	"pimote/internal/pi"
	"pimote/internal/protocol"
)

// Observer is one WebSocket client attached to a session slot.
type Observer struct {
	ClientID string
	Username string
	Windowed bool
	Attached bool
	SendRaw  func(any) bool
	Gate     *EventGate
}

// Send forwards an event live (or buffers it during a resync handshake).
func (o *Observer) Send(ev any) bool {
	if o == nil {
		return false
	}
	if o.Gate != nil {
		return o.Gate.Send(ev)
	}
	if o.SendRaw != nil {
		return o.SendRaw(ev)
	}
	return false
}

// Slot is one live pi RPC session.
type Slot struct {
	manager       *Manager
	workspacePath string

	client *pi.Client

	identityMu  sync.RWMutex
	id          string
	sessionFile string

	stateMu          sync.RWMutex
	model            *protocol.ModelRef
	thinkingLevel    string
	availableLevels  []string
	isStreaming      bool
	isCompacting     bool
	isNavigatingTree bool
	navSummarizing   bool
	sessionName      string
	autoCompaction   bool
	messageCount     int
	initialized      bool
	lastStateKey     string
	lastSettingsKey  string

	commandsMu     sync.RWMutex
	commands       []protocol.CommandInfo
	commandsKey    string
	extensionNames map[string]bool

	modelsMu      sync.Mutex
	models        []pi.Model
	modelsFetched time.Time

	metaMu     sync.RWMutex
	meta       protocol.SessionMeta
	stats      pi.SessionStats
	levels     []string
	gitBranch  *string
	gitScope   string
	metaLoaded bool

	uiMu      sync.Mutex
	pendingUI map[string]*PendingUI

	observersMu sync.RWMutex
	observers   map[string]*Observer

	queueMu        sync.Mutex
	pendingSteer   []string
	pendingFollowU []string
	runningTools   map[string]bool
	streaming      *protocol.StreamingMessage
	activeTurn     bool

	eventBuffer *EventBuffer

	refreshMu        sync.Mutex
	refreshScheduled bool

	closeMu  sync.Mutex
	closed   bool
	closedCh chan struct{}
	exitOnce sync.Once
	activity time.Time

	admissionMu    sync.Mutex
	admissionTail  chan struct{}
	admissionCount int
	admissionBytes int64

	ownership *QueueOwnership

	chat          *SessionChat
	chatPresence  *SessionChatPresence
	userChatMu    sync.Mutex
	userChatMatch *NativeChatMatch
	userChatText  string
	userChatSet   bool
}

func newSlot(m *Manager, workspacePath, sessionFile, initialID string) *Slot {
	s := &Slot{
		manager:       m,
		workspacePath: workspacePath,
		id:            initialID,
		sessionFile:   sessionFile,
		pendingUI:     make(map[string]*PendingUI),
		observers:     make(map[string]*Observer),
		runningTools:  make(map[string]bool),
		closedCh:      make(chan struct{}),
		activity:      time.Now(),
		ownership:     NewQueueOwnership(),
	}
	initialAdmission := make(chan struct{})
	close(initialAdmission)
	s.admissionTail = initialAdmission
	s.eventBuffer = NewEventBuffer(m.cfg.BufferSize, m.Mapper, HiddenCustomEntries,
		func() []string { return s.MessageEntryIDs() },
		func() *protocol.SessionMeta { return s.currentMetaPtr() })
	s.initChat()
	return s
}

func (s *Slot) initialize(ctx context.Context) error {
	ictx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := s.Client().GetState(ictx); err != nil {
		return fmt.Errorf("initialize pi session: %w", err)
	}
	s.RefreshInternal(ictx)
	if s.chat != nil {
		s.chat.ResetBranch()
	}
	s.initChatPresence()
	return nil
}

// Client returns the underlying pi RPC client.
func (s *Slot) Client() *pi.Client {
	if s == nil {
		return nil
	}
	return s.client
}

// SessionID returns the current session id.
func (s *Slot) SessionID() string {
	s.identityMu.RLock()
	defer s.identityMu.RUnlock()
	return s.id
}

// SessionFile returns the current on-disk session file path.
func (s *Slot) SessionFile() string {
	s.identityMu.RLock()
	defer s.identityMu.RUnlock()
	return s.sessionFile
}

// WorkspacePath returns the working directory of this slot.
func (s *Slot) WorkspacePath() string { return s.workspacePath }

// Closed reports whether the slot has been closed.
func (s *Slot) Closed() bool {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	return s.closed
}

// Done is closed when the slot terminates.
func (s *Slot) Done() <-chan struct{} { return s.closedCh }

func (s *Slot) setIdentity(newID, newFile string) {
	s.identityMu.Lock()
	oldID := s.id
	oldFile := s.sessionFile
	if newID != "" {
		s.id = newID
	}
	if newFile != "" {
		s.sessionFile = newFile
	}
	currentID := s.id
	currentFile := s.sessionFile
	s.identityMu.Unlock()
	if newID == "" {
		newID = oldID
	}
	if newFile == "" {
		newFile = oldFile
	}
	if s.manager != nil && (oldID != currentID || oldFile != currentFile) {
		s.manager.rotateSlot(s, oldID, currentID, currentFile)
	}
	if oldID != "" && currentID != "" && oldID != currentID {
		if s.eventBuffer != nil {
			s.eventBuffer.InvalidateReplay()
		}
		if s.manager != nil {
			s.manager.emit(&protocol.SessionReplacedEvent{
				Type:         "session_replaced",
				OldSessionID: oldID,
				NewSessionID: currentID,
				Workspace: protocol.WorkspaceInfo{
					Path: s.workspacePath,
					Name: filepath.Base(s.workspacePath),
				},
				Meta: func() *protocol.SessionMeta { m := s.Meta(); return &m }(),
			})
		}
	}
}

func modelRefFromPi(m *pi.Model) *protocol.ModelRef {
	if m == nil {
		return nil
	}
	name := strings.TrimSpace(m.Name)
	if name == "" {
		name = m.ID
	}
	return &protocol.ModelRef{Provider: m.Provider, ID: m.ID, Name: name}
}

// State returns the cached wire session state.
func (s *Slot) State() protocol.SessionState {
	s.stateMu.RLock()
	state := protocol.SessionState{
		Model:                     s.model,
		ThinkingLevel:             s.thinkingLevel,
		AvailableThinkingLevels:   append([]string{}, s.availableLevels...),
		IsStreaming:               s.isStreaming,
		IsCompacting:              s.isCompacting,
		IsNavigatingTree:          s.isNavigatingTree,
		TreeNavigationSummarizing: s.navSummarizing,
		CWD:                       s.workspacePath,
		SessionName:               s.sessionName,
		AutoCompactionEnabled:     s.autoCompaction,
		MessageCount:              s.messageCount,
	}
	if state.Model != nil {
		cp := *state.Model
		state.Model = &cp
	}
	if state.AvailableThinkingLevels == nil {
		state.AvailableThinkingLevels = []string{}
	}
	s.stateMu.RUnlock()
	state.SessionID = s.SessionID()
	state.SessionFile = s.SessionFile()
	if state.IsStreaming || state.IsCompacting || state.IsNavigatingTree {
		state.Status = "working"
	} else {
		state.Status = "idle"
	}
	return state
}

func stateSettingsKey(state protocol.SessionState) string {
	model := ""
	if state.Model != nil {
		model = state.Model.Provider + "/" + state.Model.ID + "/" + state.Model.Name
	}
	return strings.Join([]string{
		model,
		state.ThinkingLevel,
		strings.Join(state.AvailableThinkingLevels, ","),
		fmt.Sprintf("%t", state.AutoCompactionEnabled),
	}, "|")
}

func stateLiveKey(state protocol.SessionState) string {
	model := ""
	if state.Model != nil {
		model = state.Model.Provider + "/" + state.Model.ID + "/" + state.Model.Name
	}
	return strings.Join([]string{
		model,
		state.ThinkingLevel,
		fmt.Sprintf("%t", state.IsStreaming),
		fmt.Sprintf("%t", state.IsCompacting),
		fmt.Sprintf("%t", state.IsNavigatingTree),
		fmt.Sprintf("%t", state.TreeNavigationSummarizing),
		state.SessionName,
		fmt.Sprintf("%d", state.MessageCount),
		state.SessionFile,
		state.Status,
	}, "|")
}

// RefreshState fetches get_state and updates cached state, emitting changes.
func (s *Slot) RefreshState(ctx context.Context) error {
	client := s.Client()
	if client == nil {
		return errors.New("session is not running")
	}
	st, err := client.GetState(ctx)
	if err != nil {
		return err
	}
	levels, lerr := client.GetAvailableThinkingLevels(ctx)
	if lerr != nil || len(levels) == 0 {
		levels = append([]string{}, s.currentLevels()...)
	}
	if len(levels) == 0 {
		levels = []string{"off", "minimal", "low", "medium", "high", "xhigh", "max"}
	}
	name := strings.TrimSpace(st.SessionName)
	if name == "" && st.SessionFile != "" {
		name = sessionNameFromFile(st.SessionFile)
	}
	model := modelRefFromPi(st.Model)

	s.metaMu.Lock()
	s.levels = append([]string{}, levels...)
	s.metaMu.Unlock()

	s.stateMu.Lock()
	s.model = model
	s.thinkingLevel = st.ThinkingLevel
	s.availableLevels = append([]string{}, levels...)
	s.isStreaming = st.IsStreaming
	s.isCompacting = st.IsCompacting
	s.sessionName = name
	s.autoCompaction = st.AutoCompactionEnabled
	s.messageCount = st.MessageCount
	s.stateMu.Unlock()

	s.setIdentity(st.SessionID, st.SessionFile)

	state := s.State()
	s.stateMu.Lock()
	wasInitialized := s.initialized
	oldStateKey := s.lastStateKey
	oldSettingsKey := s.lastSettingsKey
	newStateKey := stateLiveKey(state)
	newSettingsKey := stateSettingsKey(state)
	s.lastStateKey = newStateKey
	s.lastSettingsKey = newSettingsKey
	s.initialized = true
	s.stateMu.Unlock()

	if wasInitialized && oldSettingsKey != "" && oldSettingsKey != newSettingsKey {
		s.emitSettingsChanged(state)
	}
	if wasInitialized && oldStateKey != "" && oldStateKey != newStateKey {
		s.emitStateChanged()
	}
	return nil
}

func (s *Slot) currentLevels() []string {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return append([]string{}, s.levels...)
}

func sessionNameFromFile(path string) string {
	if path == "" {
		return ""
	}
	idx, err := LoadIndex(path)
	if err != nil || idx == nil {
		return ""
	}
	for i := len(idx.Entries) - 1; i >= 0; i-- {
		e := idx.Entries[i]
		if jsonutil.Str(e, "type") == "session_info" {
			if name, ok := jsonutil.String(e, "name"); ok {
				return strings.TrimSpace(name)
			}
			return ""
		}
	}
	return ""
}

// RefreshStats fetches get_session_stats and recomputes metadata.
func (s *Slot) RefreshStats(ctx context.Context) error {
	client := s.Client()
	if client == nil {
		return errors.New("session is not running")
	}
	stats, err := client.GetSessionStats(ctx)
	if err != nil {
		return err
	}
	s.metaMu.Lock()
	s.stats = stats
	s.metaMu.Unlock()
	s.recomputeMeta()
	return nil
}

// RefreshCommands fetches slash commands and emits changes.
func (s *Slot) RefreshCommands(ctx context.Context) error {
	client := s.Client()
	if client == nil {
		return errors.New("session is not running")
	}
	list, err := client.GetCommands(ctx)
	if err != nil {
		return err
	}
	builtins := sessionBuiltinCommands()
	builtinNames := map[string]bool{}
	for _, b := range builtins {
		builtinNames[b.Name] = true
	}
	extensions := make([]protocol.CommandInfo, 0, len(list))
	handlers := map[string]bool{}
	for name := range builtinNames {
		handlers[name] = true
	}
	seenExt := map[string]bool{}
	for _, cmd := range list {
		if cmd.Name == "" || cmd.Source != "extension" {
			continue
		}
		if seenExt[cmd.Name] {
			continue
		}
		seenExt[cmd.Name] = true
		handlers[cmd.Name] = true
		extensions = append(extensions, protocol.CommandInfo{
			Name:        cmd.Name,
			Description: cmd.Description,
		})
	}
	skills := make([]protocol.CommandInfo, 0)
	templates := make([]protocol.CommandInfo, 0)
	seenNonExt := map[string]bool{}
	for _, cmd := range list {
		if cmd.Name == "" || cmd.Source == "extension" {
			continue
		}
		switch cmd.Source {
		case "skill":
			if handlers[cmd.Name] || seenNonExt[cmd.Name] {
				continue
			}
			seenNonExt[cmd.Name] = true
			skills = append(skills, protocol.CommandInfo{Name: cmd.Name, Description: cmd.Description, Source: "skill"})
		case "prompt":
			if handlers[cmd.Name] || seenNonExt[cmd.Name] {
				continue
			}
			seenNonExt[cmd.Name] = true
			templates = append(templates, protocol.CommandInfo{Name: cmd.Name, Description: cmd.Description, Source: "prompt"})
		}
	}
	infos := make([]protocol.CommandInfo, 0, len(skills)+len(templates)+len(extensions)+len(builtins))
	infos = append(infos, skills...)
	infos = append(infos, templates...)
	infos = append(infos, extensions...)
	infos = append(infos, builtins...)
	keyParts := make([]string, 0, len(infos))
	for _, c := range infos {
		keyParts = append(keyParts, c.Name+"\x00"+c.Description+"\x00"+c.Source+"\x00"+fmt.Sprintf("%t", c.HasArgCompletions))
	}
	key := strings.Join(keyParts, "\x01")

	extNames := make(map[string]bool, len(seenExt))
	for name := range seenExt {
		extNames[name] = true
	}
	s.commandsMu.Lock()
	changed := key != s.commandsKey
	if changed {
		s.commands = infos
		s.commandsKey = key
	}
	s.extensionNames = extNames
	s.commandsMu.Unlock()
	if changed {
		s.stateMu.RLock()
		initialized := s.initialized
		s.stateMu.RUnlock()
		if initialized {
			s.sendAll(&protocol.SessionCommandsChangedEvent{
				Type: "session_commands_changed", SessionID: s.SessionID(), Commands: infos,
			})
		}
	}
	return nil
}

func sessionBuiltinCommands() []protocol.CommandInfo {
	return []protocol.CommandInfo{
		{Name: "new", Description: "Start a new session"},
		{Name: "reload", Description: "Reload extensions and skills"},
		{Name: "tree", Description: "Navigate session history tree"},
		{Name: "login", Description: "Log in to a model provider"},
		{Name: "logout", Description: "Log out from a model provider"},
		{Name: "compact", Description: "Manually compact the session context"},
	}
}

// Commands returns the cached slash command list.
func (s *Slot) Commands() []protocol.CommandInfo {
	s.commandsMu.RLock()
	defer s.commandsMu.RUnlock()
	return append([]protocol.CommandInfo{}, s.commands...)
}

// IsExtensionCommand reports whether the named slash command is provided by
// an extension.
func (s *Slot) IsExtensionCommand(name string) bool {
	s.commandsMu.RLock()
	defer s.commandsMu.RUnlock()
	return s.extensionNames[name]
}

// RefreshInternal refreshes state, stats, commands, and git info.
func (s *Slot) RefreshInternal(ctx context.Context) {
	_ = s.RefreshState(ctx)
	_ = s.RefreshCommands(ctx)
	_ = s.RefreshStats(ctx)
	s.refreshGit()
}

func (s *Slot) scheduleRefresh() {
	s.refreshMu.Lock()
	if s.refreshScheduled {
		s.refreshMu.Unlock()
		return
	}
	s.refreshScheduled = true
	s.refreshMu.Unlock()
	go func() {
		defer func() {
			s.refreshMu.Lock()
			s.refreshScheduled = false
			s.refreshMu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if s.Closed() {
			return
		}
		_ = s.RefreshState(ctx)
		_ = s.RefreshStats(ctx)
	}()
}

// LoadIndex reads the session file into a tree index.
func (s *Slot) LoadIndex() (*Index, error) {
	path := s.SessionFile()
	if path == "" {
		return emptyIndex(), nil
	}
	idx, err := LoadIndex(path)
	if err != nil {
		if os.IsNotExist(err) {
			return emptyIndex(), nil
		}
		return nil, err
	}
	return idx, nil
}

func emptyIndex() *Index {
	return NewIndex(nil, nil)
}

// MessageEntryIDs returns the compaction-aware context message entry ids.
func (s *Slot) MessageEntryIDs() []string {
	idx, err := s.LoadIndex()
	if err != nil || idx == nil {
		return []string{}
	}
	return mapping.ExtractMessageEntryIDs(s.projectedContextEntries(idx), HiddenCustomEntries)
}

func (s *Slot) currentMetaPtr() *protocol.SessionMeta {
	s.recomputeMeta()
	meta := s.Meta()
	return &meta
}

// AvailableModels returns the model catalog, cached for 30 seconds.
func (s *Slot) AvailableModels(ctx context.Context) ([]pi.Model, error) {
	s.modelsMu.Lock()
	if s.modelsFetched.Add(30*time.Second).After(time.Now()) && s.models != nil {
		out := append([]pi.Model{}, s.models...)
		s.modelsMu.Unlock()
		return out, nil
	}
	s.modelsMu.Unlock()
	client := s.Client()
	if client == nil {
		return nil, errors.New("session is not running")
	}
	models, err := client.GetAvailableModels(ctx)
	if err != nil {
		return nil, err
	}
	s.modelsMu.Lock()
	s.models = append([]pi.Model{}, models...)
	s.modelsFetched = time.Now()
	s.modelsMu.Unlock()
	return models, nil
}

// ExtensionsBound reports whether the session has initialized its extension runtime.
func (s *Slot) ExtensionsBound() bool {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.initialized
}

// Queue returns pending steering and follow-up message texts.
func (s *Slot) Queue() (steering []string, followUp []string) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	return append([]string{}, s.pendingSteer...), append([]string{}, s.pendingFollowU...)
}

func (s *Slot) pendingSteering() []string {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	return append([]string{}, s.pendingSteer...)
}

func (s *Slot) runningToolSnapshot() ([]string, *protocol.StreamingMessage) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	ids := make([]string, 0, len(s.runningTools))
	for id := range s.runningTools {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if ids == nil {
		ids = []string{}
	}
	var streaming *protocol.StreamingMessage
	if s.streaming != nil {
		cp := *s.streaming
		cp.Content = append([]protocol.MessageContent{}, s.streaming.Content...)
		streaming = &cp
	}
	return ids, streaming
}

// CanArchive reports whether the slot has no in-flight work that an archive
// would interrupt.
func (s *Slot) CanArchive() bool {
	if s.IsWorking() {
		return false
	}
	steer, follow := s.Queue()
	if len(steer) > 0 || len(follow) > 0 {
		return false
	}
	s.uiMu.Lock()
	pending := len(s.pendingUI)
	s.uiMu.Unlock()
	return pending == 0
}

// IsWorking reports whether the session is currently active.
func (s *Slot) IsWorking() bool {
	state := s.State()
	return state.IsStreaming || state.IsCompacting || state.IsNavigatingTree
}

// Status returns the session live status string.
func (s *Slot) Status() string {
	if s.IsWorking() {
		return "working"
	}
	return "idle"
}

// sendSessionEvent delivers a session event, projecting windowed observers down
// to lightweight transcript shapes.
func (s *Slot) sendSessionEvent(ev any) {
	if ev == nil {
		return
	}
	s.observersMu.RLock()
	observers := make([]*Observer, 0, len(s.observers))
	for _, o := range s.observers {
		observers = append(observers, o)
	}
	s.observersMu.RUnlock()
	if len(observers) == 0 {
		return
	}
	typ := eventType(ev)
	projected := false
	var hist *History
	for _, o := range observers {
		out := ev
		if o.Windowed && (typ == "message_end" || typ == "custom_entry" || typ == "tool_execution_end" || typ == "agent_end") {
			if !projected {
				projected = true
				if idx, err := s.LoadIndex(); err == nil && idx != nil {
					hist = s.HistoryFor(idx)
				}
			}
			if hist != nil {
				out = transcriptEvent(ev, hist)
			}
		}
		if out != nil {
			o.Send(out)
		}
	}
}

func (s *Slot) sendAll(ev any) {
	s.observersMu.RLock()
	observers := make([]*Observer, 0, len(s.observers))
	for _, o := range s.observers {
		observers = append(observers, o)
	}
	s.observersMu.RUnlock()
	for _, o := range observers {
		o.Send(ev)
	}
}

func (s *Slot) emitGlobal(ev any) {
	if s.manager != nil {
		s.manager.emit(ev)
	}
}

func (s *Slot) emitStateChanged() {
	state := s.State()
	liveStatus := state.Status
	if s.Closed() {
		liveStatus = "idle"
	}
	s.metaMu.RLock()
	branch := s.gitBranch
	scope := s.gitScope
	s.metaMu.RUnlock()
	connected := ""
	s.observersMu.RLock()
	for id, o := range s.observers {
		if o.Attached {
			connected = id
			break
		}
	}
	s.observersMu.RUnlock()
	var connectedPtr *string
	if connected != "" {
		connectedPtr = &connected
	}
	statusPtr := &liveStatus
	count := state.MessageCount
	first := s.firstMessage()
	activeCount := 1
	wsStatus := state.Status
	if s.manager != nil {
		activeCount = 0
		anyWorking := false
		for _, slot := range s.manager.All() {
			if slot.WorkspacePath() != s.workspacePath {
				continue
			}
			activeCount++
			if slot.IsWorking() {
				anyWorking = true
			}
		}
		if activeCount == 0 {
			activeCount = 1
		}
		if anyWorking {
			wsStatus = "working"
		} else {
			wsStatus = "idle"
		}
	}
	ev := &protocol.SessionStateChangedEvent{
		Type:                        "session_state_changed",
		SessionID:                   s.SessionID(),
		WorkspacePath:               s.workspacePath,
		LiveStatus:                  statusPtr,
		ConnectedClientID:           connectedPtr,
		WorkspaceActiveSessionCount: activeCount,
		WorkspaceActiveStatus:       &wsStatus,
		GitBranch:                   branch,
		GitScope:                    scope,
		SessionName:                 state.SessionName,
		FirstMessage:                first,
		MessageCount:                &count,
	}
	s.sendAll(ev)
	s.emitGlobal(ev)
}

func (s *Slot) firstMessage() string {
	idx, err := s.LoadIndex()
	if err != nil || idx == nil {
		return ""
	}
	for _, e := range idx.Entries {
		if jsonutil.Str(e, "type") != "message" {
			continue
		}
		msg, _ := jsonutil.Map(e["message"])
		if jsonutil.Str(msg, "role") == "user" {
			text := strings.TrimSpace(ContentText(msg["content"]))
			if text != "" {
				return text
			}
		}
	}
	return ""
}

func (s *Slot) emitSettingsChanged(state protocol.SessionState) {
	s.sendAll(&protocol.SessionSettingsChangedEvent{
		Type:                    "session_settings_changed",
		SessionID:               s.SessionID(),
		Model:                   state.Model,
		ThinkingLevel:           state.ThinkingLevel,
		AvailableThinkingLevels: state.AvailableThinkingLevels,
		AutoCompactionEnabled:   state.AutoCompactionEnabled,
	})
}

func (s *Slot) setStreaming(v bool) {
	s.stateMu.Lock()
	if s.isStreaming == v {
		s.stateMu.Unlock()
		return
	}
	s.isStreaming = v
	s.stateMu.Unlock()
	s.emitStateChanged()
}

func (s *Slot) setCompacting(v bool) {
	s.stateMu.Lock()
	if s.isCompacting == v {
		s.stateMu.Unlock()
		return
	}
	s.isCompacting = v
	s.stateMu.Unlock()
	s.emitStateChanged()
}

// SetTreeNavigation updates the tree navigation indicator state.
func (s *Slot) SetTreeNavigation(active, summarizing bool) {
	s.stateMu.Lock()
	s.isNavigatingTree = active
	s.navSummarizing = summarizing
	s.stateMu.Unlock()
	s.emitStateChanged()
}

func (s *Slot) handlePiEvent(record map[string]any) {
	if record == nil {
		return
	}
	typ := jsonutil.Str(record, "type")
	if typ == "extension_ui_request" {
		s.handleUIRequest(record)
		return
	}
	if typ == "message_start" {
		if msg, ok := jsonutil.Map(record["message"]); ok {
			s.prepareChatUserMessageStart(msg)
		}
	}
	var queueSteerTexts, queueFollowTexts []string
	hasQueueUpdate := false
	s.queueMu.Lock()
	switch typ {
	case "agent_start":
		s.activeTurn = true
		s.streaming = nil
	case "agent_settled":
		s.activeTurn = false
		s.runningTools = map[string]bool{}
		s.streaming = nil
	case "message_start":
		msg, _ := jsonutil.Map(record["message"])
		if jsonutil.Str(msg, "role") == "assistant" {
			s.streaming = streamingFromRaw(msg)
		}
	case "message_update":
		var partial map[string]any
		if ame, ok := jsonutil.Map(record["assistantMessageEvent"]); ok {
			partial, _ = jsonutil.Map(ame["partial"])
		}
		if partial == nil {
			partial, _ = jsonutil.Map(record["message"])
		}
		if partial != nil && jsonutil.Str(partial, "role") == "assistant" {
			s.streaming = streamingFromRaw(partial)
		}
	case "message_end":
		msg, _ := jsonutil.Map(record["message"])
		if jsonutil.Str(msg, "role") == "assistant" {
			s.streaming = nil
		}
	case "tool_execution_start":
		id := jsonutil.Str(record, "toolCallId")
		if id != "" {
			s.runningTools[id] = true
		}
	case "tool_execution_end":
		id := jsonutil.Str(record, "toolCallId")
		delete(s.runningTools, id)
	case "queue_update":
		s.pendingSteer = stringArray(record["steering"])
		s.pendingFollowU = stringArray(record["followUp"])
		queueSteerTexts = append([]string{}, s.pendingSteer...)
		queueFollowTexts = append([]string{}, s.pendingFollowU...)
		hasQueueUpdate = true
	}
	s.queueMu.Unlock()
	if hasQueueUpdate && s.ownership != nil {
		s.ownership.SyncFromPi(QueueSteering, queueSteerTexts)
		s.ownership.SyncFromPi(QueueFollowUp, queueFollowTexts)
	}

	s.stateMu.Lock()
	switch typ {
	case "agent_start", "message_start":
		s.isStreaming = true
	case "agent_settled":
		s.isStreaming = false
	case "compaction_start":
		s.isCompacting = true
	case "compaction_end":
		s.isCompacting = false
	case "tree_navigation_start":
		s.isNavigatingTree = true
		s.navSummarizing = jsonutil.Bool(record, "summarizing")
	case "tree_navigation_end":
		s.isNavigatingTree = false
		s.navSummarizing = false
	}
	s.stateMu.Unlock()

	if typ == "message_end" {
		if msg, ok := jsonutil.Map(record["message"]); ok && jsonutil.Str(msg, "role") == "user" && s.chat != nil {
			s.handleChatUserMessageEnd(record, msg)
		} else {
			emitRecord := record
			if ok := (msg != nil); ok {
				if entryID := s.ResolveMessageEntryID(msg); entryID != "" {
					emitRecord = copyRecordWithMessage(record, msg, entryID)
				}
			}
			s.eventBuffer.OnEvent(emitRecord, s.SessionID(), s.sendSessionEvent)
		}
	} else {
		s.eventBuffer.OnEvent(record, s.SessionID(), s.sendSessionEvent)
	}
	if typ == "queue_update" && s.chat != nil {
		s.chat.RefreshQueue(len(stringArray(record["steering"])) + len(stringArray(record["followUp"])))
	}
	if typ == "agent_settled" {
		if s.ownership != nil {
			s.ownership.ClearIntents()
		}
		if s.chat != nil {
			s.chat.Settle()
		}
	}
	if (typ == "compaction_end" || typ == "tree_navigation_end") && s.chat != nil {
		s.chat.Schedule()
	}

	switch typ {
	case "agent_start", "agent_end", "agent_settled", "compaction_start", "compaction_end",
		"tree_navigation_start", "tree_navigation_end", "tool_execution_start", "tool_execution_end":
		s.emitStateChanged()
		if typ == "agent_settled" || typ == "compaction_end" {
			s.scheduleRefresh()
		}
	case "session_info_changed", "thinking_level_changed", "model_changed", "message_end", "entry_appended":
		s.scheduleRefresh()
	}
}

func streamingFromRaw(msg map[string]any) *protocol.StreamingMessage {
	if msg == nil {
		return nil
	}
	role := jsonutil.Str(msg, "role")
	if role == "" {
		return nil
	}
	out := &protocol.StreamingMessage{Role: role}
	if blocks, ok := jsonutil.Slice(msg["content"]); ok {
		for _, raw := range blocks {
			block, ok := jsonutil.Map(raw)
			if !ok {
				continue
			}
			t := jsonutil.Str(block, "type")
			switch t {
			case "text":
				out.Content = append(out.Content, protocol.MessageContent{Type: "text", Text: jsonutil.Str(block, "text")})
			case "thinking":
				out.Content = append(out.Content, protocol.MessageContent{Type: "thinking", Text: jsonutil.Str(block, "thinking")})
			case "toolCall":
				out.Content = append(out.Content, protocol.MessageContent{
					Type:       "tool_call",
					ToolCallID: jsonutil.Str(block, "id"),
					ToolName:   jsonutil.Str(block, "name"),
					Args:       block["arguments"],
				})
			}
		}
	}
	if out.Content == nil {
		out.Content = []protocol.MessageContent{}
	}
	if usage, ok := jsonutil.Map(msg["usage"]); ok {
		out.Usage = mapping.MapAgentMessageUsage(usage)
	}
	return out
}

func (s *Slot) handleExit(err error) {
	s.exitOnce.Do(func() {
		reason := "killed"
		s.closeMu.Lock()
		if s.closed {
			reason = "closed"
		}
		s.closeMu.Unlock()
		s.resolveAllPendingUI(nil)
		if s.manager != nil {
			s.manager.unregisterSlot(s)
		}
		s.closeChannels()
		s.manager.hooksMu.RLock()
		onClosed := s.manager.hooks.OnClosed
		s.manager.hooksMu.RUnlock()
		if onClosed != nil {
			onClosed(s, reason)
		}
	})
}

func (s *Slot) closeChannels() {
	select {
	case <-s.closedCh:
	default:
		close(s.closedCh)
	}
}

// Close shuts down the pi subprocess and releases resources.
func (s *Slot) Close(ctx context.Context) error {
	s.closeMu.Lock()
	if s.closed {
		s.closeMu.Unlock()
		return nil
	}
	s.closed = true
	s.closeMu.Unlock()
	s.resolveAllPendingUI(nil)
	if client := s.Client(); client != nil {
		_ = client.Shutdown(ctx)
	}
	if s.manager != nil {
		s.manager.unregisterSlot(s)
	}
	s.closeChannels()
	return nil
}

// PublishRecord feeds a synthetic event through the event buffer.
func (s *Slot) PublishRecord(record map[string]any) {
	s.handlePiEvent(record)
}

// BridgeNavigate executes navigate_tree through the bundled extension.
func (s *Slot) BridgeNavigate(ctx context.Context, targetID string, options map[string]any) (map[string]any, error) {
	return s.bridgeCall(ctx, map[string]any{
		"op":       "navigate_tree",
		"targetId": targetID,
		"options":  options,
	})
}

// BridgeSetTreeLabel executes set_tree_label through the bundled extension.
func (s *Slot) BridgeSetTreeLabel(ctx context.Context, entryID string, label *string) (map[string]any, error) {
	req := map[string]any{"op": "set_tree_label", "entryId": entryID}
	if label != nil {
		req["label"] = *label
	} else {
		req["label"] = nil
	}
	return s.bridgeCall(ctx, req)
}

func (s *Slot) bridgeCall(ctx context.Context, req map[string]any) (map[string]any, error) {
	client := s.Client()
	if client == nil {
		return nil, errors.New("session is not running")
	}
	tmp, err := os.CreateTemp(configTempDir(), "pimote-bridge-*.json")
	if err != nil {
		return nil, err
	}
	resultPath := tmp.Name()
	_ = tmp.Close()
	_ = os.Remove(resultPath)
	defer os.Remove(resultPath)
	req["resultPath"] = resultPath
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	arg := base64.RawURLEncoding.EncodeToString(raw)
	if _, err := client.Prompt(ctx, "/"+bridgeCommandName+" "+arg, nil, ""); err != nil {
		return nil, err
	}
	return waitResultFile(ctx, resultPath)
}

func configTempDir() string {
	dir := filepath.Join(os.TempDir(), "pimote-bridge")
	_ = os.MkdirAll(dir, 0o700)
	return dir
}

func waitResultFile(ctx context.Context, path string) (map[string]any, error) {
	deadline := time.Now().Add(30 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	for {
		data, err := os.ReadFile(path)
		if err == nil && len(data) > 0 {
			var out map[string]any
			if jerr := json.Unmarshal(data, &out); jerr != nil {
				return nil, fmt.Errorf("decode bridge result: %w", jerr)
			}
			if ok, _ := out["ok"].(bool); !ok {
				msg, _ := out["error"].(string)
				if msg == "" {
					msg = "bridge operation failed"
				}
				return nil, errors.New(msg)
			}
			return out, nil
		}
		if time.Now().After(deadline) {
			return nil, errors.New("bridge operation timed out")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// SetSessionName updates the pi session name.
func (s *Slot) SetSessionName(ctx context.Context, name string) error {
	client := s.Client()
	if client == nil {
		return errors.New("session is not running")
	}
	if err := client.SetSessionName(ctx, name); err != nil {
		return err
	}
	s.stateMu.Lock()
	s.sessionName = strings.TrimSpace(name)
	s.stateMu.Unlock()
	s.emitStateChanged()
	s.emitGlobal(&protocol.SessionRenamedEvent{
		Type: "session_renamed", SessionID: s.SessionID(), WorkspacePath: s.workspacePath, Name: strings.TrimSpace(name),
	})
	return nil
}

const (
	maxPromptAdmissions    = 16
	maxPromptAdmissionSize = 16 * 1024 * 1024
)

var errSessionBusyAdmitting = errors.New("Session is busy admitting prompts")

// ReservePromptAdmission reserves prompt admission capacity and returns a
// release function. It mirrors Pimote's PromptAdmission.reserve guard.
func (s *Slot) ReservePromptAdmission(bytes int64) (func(), error) {
	s.admissionMu.Lock()
	defer s.admissionMu.Unlock()
	if s.admissionCount >= maxPromptAdmissions || s.admissionBytes+bytes > maxPromptAdmissionSize {
		return nil, errSessionBusyAdmitting
	}
	s.admissionCount++
	s.admissionBytes += bytes
	released := false
	return func() {
		s.admissionMu.Lock()
		if !released {
			released = true
			s.admissionCount--
			s.admissionBytes -= bytes
		}
		s.admissionMu.Unlock()
	}, nil
}

// RunPromptAdmission reserves capacity and serializes prompt dispatch in FIFO
// order, matching Pimote's PromptAdmission.run.
func (s *Slot) RunPromptAdmission(bytes int64, fn func() error) error {
	s.admissionMu.Lock()
	if s.admissionCount >= maxPromptAdmissions || s.admissionBytes+bytes > maxPromptAdmissionSize {
		s.admissionMu.Unlock()
		return errSessionBusyAdmitting
	}
	s.admissionCount++
	s.admissionBytes += bytes
	prev := s.admissionTail
	next := make(chan struct{})
	s.admissionTail = next
	s.admissionMu.Unlock()
	<-prev
	defer func() {
		close(next)
		s.admissionMu.Lock()
		s.admissionCount--
		s.admissionBytes -= bytes
		s.admissionMu.Unlock()
	}()
	return fn()
}
