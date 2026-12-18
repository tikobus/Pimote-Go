package protocol

import "encoding/json"

func marshalJSON(v any) ([]byte, error) {
	return json.Marshal(v)
}

// TranscriptAnchor selects a position in the transcript.
type TranscriptAnchor struct {
	Kind    string `json:"kind"`
	EntryID string `json:"entryId,omitempty"`
	Role    string `json:"role,omitempty"`
}

// TranscriptQuery asks for a window of transcript entries.
type TranscriptQuery struct {
	Anchor        TranscriptAnchor `json:"anchor"`
	LeafID        string           `json:"leafId,omitempty"`
	Count         int              `json:"count"`
	MaxBytes      int              `json:"maxBytes,omitempty"`
	KnownEntryIDs []string         `json:"knownEntryIds,omitempty"`
}

// TranscriptEntry is one visible or structural transcript row.
type TranscriptEntry struct {
	ID            string        `json:"id"`
	ParentID      *string       `json:"parentId"`
	Type          string        `json:"type"`
	Visible       bool          `json:"visible"`
	OwnerEntryID  string        `json:"ownerEntryId,omitempty"`
	ActionEntryID string        `json:"actionEntryId,omitempty"`
	Message       *AgentMessage `json:"message,omitempty"`
}

// TranscriptWindow is one page of transcript entries.
type TranscriptWindow struct {
	Entries   []TranscriptEntry `json:"entries"`
	HasOlder  bool              `json:"hasOlder"`
	HasNewer  bool              `json:"hasNewer"`
	AnchorID  string            `json:"anchorId,omitempty"`
	FirstID   string            `json:"firstId,omitempty"`
	LastID    string            `json:"lastId,omitempty"`
}

// TranscriptAttachment opts a connection into windowed transcript delivery.
type TranscriptAttachment struct {
	Initial *TranscriptQuery `json:"initial,omitempty"`
}

// PimoteTreeNode is a node in the session tree response.
type PimoteTreeNode struct {
	ID               string           `json:"id"`
	Type             string           `json:"type"`
	Role             *string          `json:"role,omitempty"`
	CustomType       *string          `json:"customType,omitempty"`
	Preview          string           `json:"preview"`
	ConversationText *string          `json:"conversationText,omitempty"`
	Timestamp        string           `json:"timestamp"`
	Label            *string          `json:"label,omitempty"`
	LabelTimestamp   *string          `json:"labelTimestamp,omitempty"`
	Children         []PimoteTreeNode `json:"children"`
}

// GetTreeResponseData is the response payload for get_tree.
type GetTreeResponseData struct {
	Tree          []PimoteTreeNode `json:"tree"`
	CurrentLeafID *string          `json:"currentLeafId"`
}
