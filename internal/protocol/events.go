package protocol

// AgentStartEvent is emitted when an agent run starts.
type AgentStartEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Cursor    int64  `json:"cursor"`
	Timestamp string `json:"timestamp,omitempty"`
}

// AgentEndEvent closes one low-level agent run.
type AgentEndEvent struct {
	Type            string   `json:"type"`
	SessionID       string   `json:"sessionId"`
	Cursor          int64    `json:"cursor"`
	Timestamp       string   `json:"timestamp,omitempty"`
	LeafID          *string  `json:"leafId,omitempty"`
	Error           string   `json:"error,omitempty"`
	WillRetry       bool     `json:"willRetry,omitempty"`
	MessageEntryIDs []string `json:"messageEntryIds,omitempty"`
}

// AgentSettledEvent signals the authoritative idle boundary.
type AgentSettledEvent struct {
	Type      string       `json:"type"`
	SessionID string       `json:"sessionId"`
	Cursor    int64        `json:"cursor"`
	Timestamp string       `json:"timestamp,omitempty"`
	Aborted   bool         `json:"aborted,omitempty"`
	Meta      *SessionMeta `json:"meta,omitempty"`
}

// QueueUpdateEvent is the authoritative pending input snapshot.
type QueueUpdateEvent struct {
	Type      string   `json:"type"`
	SessionID string   `json:"sessionId"`
	Cursor    int64    `json:"cursor"`
	Timestamp string   `json:"timestamp,omitempty"`
	Steering  []string `json:"steering"`
	FollowUp  []string `json:"followUp"`
}

// SessionChatEvent carries a session chat snapshot.
type SessionChatEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Cursor    int64  `json:"cursor"`
	Timestamp string `json:"timestamp,omitempty"`
	Chat      any    `json:"chat"`
}

// TurnStartEvent starts one assistant turn.
type TurnStartEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Cursor    int64  `json:"cursor"`
	Timestamp string `json:"timestamp,omitempty"`
}

// TurnEndEvent ends one assistant turn.
type TurnEndEvent struct {
	Type      string       `json:"type"`
	SessionID string       `json:"sessionId"`
	Cursor    int64        `json:"cursor"`
	Timestamp string       `json:"timestamp,omitempty"`
	Meta      *SessionMeta `json:"meta,omitempty"`
}

// SessionMetaUpdatedEvent carries refreshed session metadata.
type SessionMetaUpdatedEvent struct {
	Type      string      `json:"type"`
	SessionID string      `json:"sessionId"`
	Cursor    int64       `json:"cursor"`
	Timestamp string      `json:"timestamp,omitempty"`
	Meta      SessionMeta `json:"meta"`
}

// MessageStartEvent marks the start of one message.
type MessageStartEvent struct {
	Type            string `json:"type"`
	SessionID       string `json:"sessionId"`
	Cursor          int64  `json:"cursor"`
	Timestamp       string `json:"timestamp,omitempty"`
	Role            string `json:"role"`
	Usage           *Usage `json:"usage,omitempty"`
	CustomType      string `json:"customType,omitempty"`
	Display         *bool  `json:"display,omitempty"`
	ClientMessageID string `json:"clientMessageId,omitempty"`
}

// MessageUpdateContent is the streaming content fragment.
type MessageUpdateContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// MessageUpdateEvent is a delta-only assistant stream update.
type MessageUpdateEvent struct {
	Type         string               `json:"type"`
	SessionID    string               `json:"sessionId"`
	Cursor       int64                `json:"cursor"`
	Timestamp    string               `json:"timestamp,omitempty"`
	ContentIndex int                  `json:"contentIndex"`
	Subtype      string               `json:"subtype"`
	Content      MessageUpdateContent `json:"content"`
	Usage        *Usage               `json:"usage,omitempty"`
	ToolCallID   string               `json:"toolCallId,omitempty"`
	ToolName     string               `json:"toolName,omitempty"`
}

// MessageEndEvent marks a finalized message.
type MessageEndEvent struct {
	Type                 string           `json:"type"`
	SessionID            string           `json:"sessionId"`
	Cursor               int64            `json:"cursor"`
	Timestamp            string           `json:"timestamp,omitempty"`
	Message              AgentMessage     `json:"message"`
	ClientMessageID      string           `json:"clientMessageId,omitempty"`
	ToolCallPresentation any              `json:"toolCallPresentation,omitempty"`
	Entry                *TranscriptEntry `json:"entry,omitempty"`
}

// CustomEntryEvent surfaces a persisted custom entry with a renderer.
type CustomEntryEvent struct {
	Type      string           `json:"type"`
	SessionID string           `json:"sessionId"`
	Cursor    int64            `json:"cursor"`
	Timestamp string           `json:"timestamp,omitempty"`
	Message   AgentMessage     `json:"message"`
	Entry     *TranscriptEntry `json:"entry,omitempty"`
}

// ToolExecutionStartEvent announces a tool call.
type ToolExecutionStartEvent struct {
	Type       string `json:"type"`
	SessionID  string `json:"sessionId"`
	Cursor     int64  `json:"cursor"`
	Timestamp  string `json:"timestamp,omitempty"`
	ToolName   string `json:"toolName"`
	ToolCallID string `json:"toolCallId"`
	Args       any    `json:"args"`
}

// ToolExecutionUpdateEvent streams partial tool output.
type ToolExecutionUpdateEvent struct {
	Type       string `json:"type"`
	SessionID  string `json:"sessionId"`
	Cursor     int64  `json:"cursor"`
	Timestamp  string `json:"timestamp,omitempty"`
	ToolCallID string `json:"toolCallId"`
	Content    string `json:"content"`
	Replace    bool   `json:"replace,omitempty"`
}

// ToolExecutionEndEvent finishes a tool call.
type ToolExecutionEndEvent struct {
	Type       string   `json:"type"`
	SessionID  string   `json:"sessionId"`
	Cursor     int64    `json:"cursor"`
	Timestamp  string   `json:"timestamp,omitempty"`
	ToolCallID string   `json:"toolCallId"`
	Result     any      `json:"result"`
	IsError    bool     `json:"isError,omitempty"`
	DurationMs *float64 `json:"durationMs,omitempty"`
}

// AutoCompactionStartEvent reports why compaction began.
type AutoCompactionStartEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Cursor    int64  `json:"cursor"`
	Timestamp string `json:"timestamp,omitempty"`
	Reason    string `json:"reason"`
}

// AutoCompactionEndEvent reports a compaction result.
type AutoCompactionEndEvent struct {
	Type         string       `json:"type"`
	SessionID    string       `json:"sessionId"`
	Cursor       int64        `json:"cursor"`
	Timestamp    string       `json:"timestamp,omitempty"`
	Result       any          `json:"result"`
	Aborted      bool         `json:"aborted"`
	WillRetry    bool         `json:"willRetry"`
	ErrorMessage string       `json:"errorMessage,omitempty"`
	Meta         *SessionMeta `json:"meta,omitempty"`
}

// AutoRetryStartEvent starts an automatic retry backoff.
type AutoRetryStartEvent struct {
	Type         string `json:"type"`
	SessionID    string `json:"sessionId"`
	Cursor       int64  `json:"cursor"`
	Timestamp    string `json:"timestamp,omitempty"`
	Attempt      int    `json:"attempt"`
	MaxAttempts  int    `json:"maxAttempts"`
	DelayMs      int    `json:"delayMs"`
	ErrorMessage string `json:"errorMessage"`
}

// AutoRetryEndEvent ends an automatic retry attempt.
type AutoRetryEndEvent struct {
	Type       string `json:"type"`
	SessionID  string `json:"sessionId"`
	Cursor     int64  `json:"cursor"`
	Timestamp  string `json:"timestamp,omitempty"`
	Success    bool   `json:"success"`
	Attempt    int    `json:"attempt"`
	FinalError string `json:"finalError,omitempty"`
}

// ExtensionErrorEvent reports an extension failure.
type ExtensionErrorEvent struct {
	Type          string `json:"type"`
	SessionID     string `json:"sessionId"`
	Cursor        int64  `json:"cursor"`
	Timestamp     string `json:"timestamp,omitempty"`
	Error         string `json:"error"`
	ExtensionName string `json:"extensionName,omitempty"`
}

// TreeNavigationStartEvent starts a branch switch.
type TreeNavigationStartEvent struct {
	Type        string `json:"type"`
	SessionID   string `json:"sessionId"`
	Cursor      int64  `json:"cursor"`
	Timestamp   string `json:"timestamp,omitempty"`
	TargetID    string `json:"targetId"`
	Summarizing bool   `json:"summarizing"`
}

// TreeNavigationEndEvent ends a branch switch.
type TreeNavigationEndEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Cursor    int64  `json:"cursor"`
	Timestamp string `json:"timestamp,omitempty"`
}

// BashExecutionUpdateEvent streams native bash output (ephemeral, no cursor).
type BashExecutionUpdateEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Timestamp string `json:"timestamp,omitempty"`
	ID        string `json:"id,omitempty"`
	Delta     string `json:"delta"`
}

// QueuedDraftsRestoredEvent carries restored queued prompt texts.
type QueuedDraftsRestoredEvent struct {
	Type      string   `json:"type"`
	SessionID string   `json:"sessionId"`
	Steering  []string `json:"steering"`
	FollowUp  []string `json:"followUp"`
}

// ExtensionUIRequestEvent is a pending extension UI request.
type ExtensionUIRequestEvent struct {
	Type              string         `json:"type"`
	SessionID         string         `json:"sessionId"`
	RequestID         string         `json:"requestId"`
	Method            string         `json:"method"`
	AllowCustomAnswer bool           `json:"allowCustomAnswer,omitempty"`
	Fields            map[string]any `json:"-"`
}

// MarshalJSON flattens method-specific fields into the event object.
func (e ExtensionUIRequestEvent) MarshalJSON() ([]byte, error) {
	m := make(map[string]any, len(e.Fields)+6)
	for k, v := range e.Fields {
		m[k] = v
	}
	m["type"] = e.Type
	m["sessionId"] = e.SessionID
	m["requestId"] = e.RequestID
	m["method"] = e.Method
	if e.AllowCustomAnswer {
		m["allowCustomAnswer"] = true
	}
	return marshalJSON(m)
}

// ExtensionUIResolvedEvent marks a dialog as resolved.
type ExtensionUIResolvedEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	RequestID string `json:"requestId"`
}

// SessionRenamedEvent broadcasts a session display name change.
type SessionRenamedEvent struct {
	Type          string `json:"type"`
	SessionID     string `json:"sessionId"`
	WorkspacePath string `json:"workspacePath"`
	Name          string `json:"name"`
}

// SessionArchivedEvent broadcasts an archive flag change.
type SessionArchivedEvent struct {
	Type          string `json:"type"`
	SessionID     string `json:"sessionId"`
	WorkspacePath string `json:"workspacePath"`
	Archived      bool   `json:"archived"`
}

// SessionClosedEvent broadcasts that a live session closed.
type SessionClosedEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Reason    string `json:"reason,omitempty"`
}

// SessionDeletedEvent broadcasts that a session was deleted.
type SessionDeletedEvent struct {
	Type          string `json:"type"`
	SessionID     string `json:"sessionId"`
	WorkspacePath string `json:"workspacePath"`
}

// SessionOpenedEvent broadcasts that a live session became available.
type SessionOpenedEvent struct {
	Type      string        `json:"type"`
	SessionID string        `json:"sessionId"`
	Workspace WorkspaceInfo `json:"workspace"`
}

// SessionReplacedEvent carries a runtime replacement snapshot.
type SessionReplacedEvent struct {
	Type         string        `json:"type"`
	OldSessionID string        `json:"oldSessionId"`
	NewSessionID string        `json:"newSessionId"`
	Workspace    WorkspaceInfo `json:"workspace"`
	Meta         *SessionMeta  `json:"meta,omitempty"`
	Commands     []CommandInfo `json:"commands,omitempty"`
}

// SessionStateChangedEvent drives sidebar status badges.
type SessionStateChangedEvent struct {
	Type                        string  `json:"type"`
	SessionID                   string  `json:"sessionId"`
	WorkspacePath               string  `json:"workspacePath"`
	LiveStatus                  *string `json:"liveStatus"`
	ConnectedClientID           *string `json:"connectedClientId"`
	WorkspaceActiveSessionCount int     `json:"workspaceActiveSessionCount"`
	WorkspaceActiveStatus       *string `json:"workspaceActiveStatus"`
	GitBranch                   *string `json:"gitBranch,omitempty"`
	GitScope                    string  `json:"gitScope,omitempty"`
	SessionName                 string  `json:"sessionName,omitempty"`
	FirstMessage                string  `json:"firstMessage,omitempty"`
	MessageCount                *int    `json:"messageCount,omitempty"`
}

// SessionSettingsChangedEvent broadcasts model/thinking settings changes.
type SessionSettingsChangedEvent struct {
	Type                    string    `json:"type"`
	SessionID               string    `json:"sessionId"`
	Model                   *ModelRef `json:"model"`
	ThinkingLevel           string    `json:"thinkingLevel"`
	AvailableThinkingLevels []string  `json:"availableThinkingLevels"`
	AutoCompactionEnabled   bool      `json:"autoCompactionEnabled"`
}

// SessionCommandsChangedEvent broadcasts refreshed slash commands.
type SessionCommandsChangedEvent struct {
	Type      string        `json:"type"`
	SessionID string        `json:"sessionId"`
	Commands  []CommandInfo `json:"commands"`
}

// ConnectionRestoredEvent completes a reconnect handshake.
type ConnectionRestoredEvent struct {
	Type      string        `json:"type"`
	SessionID string        `json:"sessionId"`
	Cursor    *int64        `json:"cursor,omitempty"`
	ReplayID  string        `json:"replayId,omitempty"`
	State     *SessionState `json:"state,omitempty"`
}

// SessionRestoreEvent reports restore progress.
type SessionRestoreEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Mode      string `json:"mode"`
	Status    string `json:"status"`
}

// BufferedEventsEvent replays missed events.
type BufferedEventsEvent struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId"`
	Events    []any  `json:"events"`
}

// FullResyncEvent carries a complete transcript snapshot.
type FullResyncEvent struct {
	Type                    string            `json:"type"`
	SessionID               string            `json:"sessionId"`
	Cursor                  int64             `json:"cursor,omitempty"`
	ReplayID                string            `json:"replayId,omitempty"`
	Reason                  string            `json:"reason,omitempty"`
	PendingSteeringMessages []string          `json:"pendingSteeringMessages,omitempty"`
	Chat                    any               `json:"chat,omitempty"`
	State                   SessionState      `json:"state"`
	Messages                []AgentMessage    `json:"messages"`
	BranchEntryIDs          []string          `json:"branchEntryIds,omitempty"`
	StreamingMessage        *StreamingMessage `json:"streamingMessage,omitempty"`
	RunningToolCallIDs      []string          `json:"runningToolCallIds,omitempty"`
	CodemodeExecutions      any               `json:"codemodeExecutions,omitempty"`
}

// FullResyncStartEvent announces a chunked full resync.
type FullResyncStartEvent struct {
	Type                    string            `json:"type"`
	SessionID               string            `json:"sessionId"`
	Cursor                  int64             `json:"cursor,omitempty"`
	ReplayID                string            `json:"replayId,omitempty"`
	SnapshotID              string            `json:"snapshotId"`
	TotalMessages           int               `json:"totalMessages"`
	TotalBranchEntryIDs     int               `json:"totalBranchEntryIds,omitempty"`
	HasStreamingMessage     bool              `json:"hasStreamingMessage,omitempty"`
	HasRunningToolCallIDs   bool              `json:"hasRunningToolCallIds,omitempty"`
	HasCodemodeExecutions   bool              `json:"hasCodemodeExecutions,omitempty"`
	HasChat                 bool              `json:"hasChat,omitempty"`
	Reason                  string            `json:"reason,omitempty"`
	PendingSteeringMessages []string          `json:"pendingSteeringMessages,omitempty"`
	Chat                    any               `json:"chat,omitempty"`
	State                   SessionState      `json:"state"`
	BranchEntryIDs          []string          `json:"branchEntryIds,omitempty"`
	StreamingMessage        *StreamingMessage `json:"streamingMessage,omitempty"`
	RunningToolCallIDs      []string          `json:"runningToolCallIds,omitempty"`
	CodemodeExecutions      any               `json:"codemodeExecutions,omitempty"`
}

// FullResyncChunkEvent is one ordered page of snapshot messages.
type FullResyncChunkEvent struct {
	Type       string         `json:"type"`
	SessionID  string         `json:"sessionId"`
	SnapshotID string         `json:"snapshotId"`
	Offset     int            `json:"offset"`
	Messages   []AgentMessage `json:"messages"`
}

// FullResyncBranchChunkEvent is one ordered page of branch entry IDs.
type FullResyncBranchChunkEvent struct {
	Type       string   `json:"type"`
	SessionID  string   `json:"sessionId"`
	SnapshotID string   `json:"snapshotId"`
	Offset     int      `json:"offset"`
	IDs        []string `json:"ids"`
}

// FullResyncJsonChunkEvent is one UTF-8-safe fragment of serialized messages.
type FullResyncJsonChunkEvent struct {
	Type       string `json:"type"`
	SessionID  string `json:"sessionId"`
	SnapshotID string `json:"snapshotId"`
	Offset     int    `json:"offset"`
	Data       string `json:"data"`
	Final      bool   `json:"final"`
}

// FullResyncDataChunkEvent is one fragment of a large resync field.
type FullResyncDataChunkEvent struct {
	Type       string `json:"type"`
	SessionID  string `json:"sessionId"`
	SnapshotID string `json:"snapshotId"`
	Field      string `json:"field"`
	Offset     int    `json:"offset"`
	Data       string `json:"data"`
	Final      bool   `json:"final"`
}

// TranscriptSyncEvent refreshes a windowed observer's transient state.
type TranscriptSyncEvent struct {
	Type                    string            `json:"type"`
	SessionID               string            `json:"sessionId"`
	Cursor                  int64             `json:"cursor"`
	ReplayID                string            `json:"replayId"`
	LeafID                  *string           `json:"leafId"`
	Window                  *TranscriptWindow `json:"window,omitempty"`
	Reason                  string            `json:"reason,omitempty"`
	PendingSteeringMessages []string          `json:"pendingSteeringMessages,omitempty"`
	Chat                    any               `json:"chat,omitempty"`
	State                   SessionState      `json:"state"`
	StreamingMessage        *StreamingMessage `json:"streamingMessage,omitempty"`
	RunningToolCallIDs      []string          `json:"runningToolCallIds,omitempty"`
	CodemodeExecutions      any               `json:"codemodeExecutions,omitempty"`
}

// SessionConflictEvent warns about competing pi processes.
type SessionConflictEvent struct {
	Type      string                `json:"type"`
	SessionID string                `json:"sessionId"`
	Processes []SessionConflictProc `json:"processes"`
}

// SessionConflictProc describes one competing process.
type SessionConflictProc struct {
	PID     int    `json:"pid"`
	Command string `json:"command"`
}
