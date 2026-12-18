package protocol

// PromptOutcome is the disposition returned for a plain prompt command.
type PromptOutcome string

const (
	PromptOutcomeStarted PromptOutcome = "started"
	PromptOutcomeQueued  PromptOutcome = "queued"
	PromptOutcomeHandled PromptOutcome = "handled"
)

// PromptResponseData is the response data for a plain prompt.
type PromptResponseData struct {
	Outcome PromptOutcome `json:"outcome"`
}

// ChatDelivery selects how a chat post is delivered to the agent.
type ChatDelivery string

const (
	ChatDeliverySteer    ChatDelivery = "steer"
	ChatDeliveryFollowUp ChatDelivery = "followUp"
	ChatDeliveryNextTurn ChatDelivery = "nextTurn"
)

// SubmitChatMessageCommand posts a message to the session chat.
type SubmitChatMessageCommand struct {
	Type                      string       `json:"type"`
	SessionID                 string       `json:"sessionId,omitempty"`
	Message                   string       `json:"message"`
	Delivery                  ChatDelivery `json:"delivery"`
	Images                    []string     `json:"images,omitempty"`
	ClientMessageID           string       `json:"clientMessageId,omitempty"`
	ArchiveAfterReplyRevision string       `json:"archiveAfterReplyRevision,omitempty"`
}

// RecallChatMessageCommand recalls a queued chat message.
type RecallChatMessageCommand struct {
	Type         string `json:"type"`
	SessionID    string `json:"sessionId,omitempty"`
	SubmissionID string `json:"submissionId"`
}

// SetChatHoldCommand manually holds or releases a chat kickoff.
type SetChatHoldCommand struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId,omitempty"`
	Held      bool   `json:"held"`
}

// SetChatTypingCommand updates a participant's typing state.
type SetChatTypingCommand struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId,omitempty"`
	Typing    bool   `json:"typing"`
}

// RunChatNowCommand asks the current chat kickoff to start immediately.
type RunChatNowCommand struct {
	Type      string `json:"type"`
	SessionID string `json:"sessionId,omitempty"`
}

// ChatPendingMessage is one queued chat post shown to clients.
type ChatPendingMessage struct {
	SubmissionID string       `json:"submissionId"`
	Username     string       `json:"username"`
	Message      string       `json:"message"`
	Delivery     ChatDelivery `json:"delivery"`
	Images       []string     `json:"images,omitempty"`
}

// ChatKickoff is the pending chat batch countdown state.
type ChatKickoff struct {
	Held        bool   `json:"held"`
	ManualHeld  bool   `json:"manualHeld,omitempty"`
	HeldBy      string `json:"heldBy,omitempty"`
	AutoHeld    bool   `json:"autoHeld,omitempty"`
	PausedAtMs  *int64 `json:"pausedAtMs,omitempty"`
	DeadlineMs  int64  `json:"deadlineMs"`
	StartedAtMs int64  `json:"startedAtMs"`
	Error       string `json:"error,omitempty"`
}

// SessionChatSnapshot is broadcast in session snapshots and session_chat events.
type SessionChatSnapshot struct {
	Participants []string             `json:"participants"`
	Pending      []ChatPendingMessage `json:"pending"`
	TypingUsers  []string             `json:"typingUsers,omitempty"`
	Kickoff      *ChatKickoff         `json:"kickoff,omitempty"`
}
