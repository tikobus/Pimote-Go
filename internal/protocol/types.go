// Package protocol holds the shared Pimote wire shapes.
package protocol

// RepoInfo carries git facts for a repository row.
type RepoInfo struct {
	Path         string   `json:"path"`
	Name         string   `json:"name"`
	Branch       *string  `json:"branch"`
	Dirty        bool     `json:"dirty"`
	Ahead        int      `json:"ahead"`
	Behind       int      `json:"behind"`
	WorktreePath string   `json:"worktreePath,omitempty"`
	LastActivity int64    `json:"lastActivity,omitempty"`
	Missing      bool     `json:"missing,omitempty"`
	Tags         []string `json:"tags,omitempty"`
}

// PersonaInfo is front matter from a persona's AGENTS.md.
type PersonaInfo struct {
	Name        string `json:"name,omitempty"`
	Description string `json:"description,omitempty"`
}

// HubInfo describes a discovered hub.
type HubInfo struct {
	Representation string `json:"representation"`
}

// WorkspaceInfo is a workspace row as served by list_workspaces and session events.
type WorkspaceInfo struct {
	Path                 string       `json:"path"`
	Name                 string       `json:"name"`
	Nature               string       `json:"nature"`
	Persona              *PersonaInfo `json:"persona,omitempty"`
	ShortcutCount        int          `json:"shortcutCount"`
	Favorite             bool         `json:"favorite"`
	Archived             bool         `json:"archived"`
	Tags                 []string     `json:"tags"`
	Missing              bool         `json:"missing"`
	Hub                  *HubInfo     `json:"hub,omitempty"`
	Repos                []RepoInfo   `json:"repos,omitempty"`
	Repo                 *RepoInfo    `json:"repo,omitempty"`
	UserTags             []string     `json:"userTags,omitempty"`
	LastActivity         int64        `json:"lastActivity,omitempty"`
	ActiveSessionCount   int          `json:"activeSessionCount"`
	ExternalProcessCount int          `json:"externalProcessCount"`
}

// SessionInfo is one row of list_sessions.
type SessionInfo struct {
	ID           string   `json:"id"`
	Name         string   `json:"name,omitempty"`
	Created      string   `json:"created"`
	Modified     string   `json:"modified"`
	MessageCount int      `json:"messageCount"`
	FirstMessage string   `json:"firstMessage,omitempty"`
	Archived     bool     `json:"archived"`
	OpenUsers    []string `json:"openUsers,omitempty"`
	LiveStatus   *string  `json:"liveStatus"`
	CWD          string   `json:"cwd,omitempty"`
}

// ModelRef is the compact model shown in session state.
type ModelRef struct {
	Provider string `json:"provider"`
	ID       string `json:"id"`
	Name     string `json:"name"`
}

// SessionState is the client-visible runtime state of a session.
type SessionState struct {
	Model                     *ModelRef `json:"model"`
	ThinkingLevel             string    `json:"thinkingLevel"`
	AvailableThinkingLevels   []string  `json:"availableThinkingLevels"`
	IsStreaming               bool      `json:"isStreaming"`
	IsCompacting              bool      `json:"isCompacting"`
	IsNavigatingTree          bool      `json:"isNavigatingTree,omitempty"`
	TreeNavigationSummarizing bool      `json:"treeNavigationSummarizing,omitempty"`
	SessionFile               string    `json:"sessionFile,omitempty"`
	SessionID                 string    `json:"sessionId"`
	CWD                       string    `json:"cwd,omitempty"`
	SessionName               string    `json:"sessionName,omitempty"`
	AutoCompactionEnabled     bool      `json:"autoCompactionEnabled"`
	MessageCount              int       `json:"messageCount"`
	Status                    string    `json:"status,omitempty"`
}

// ContextUsage mirrors Pimote's SessionMeta context usage.
type ContextUsage struct {
	Percent       *float64 `json:"percent"`
	ContextWindow int      `json:"contextWindow"`
}

// SessionMeta is supplemental session metadata.
type SessionMeta struct {
	GitBranch      *string       `json:"gitBranch"`
	GitScope       string        `json:"gitScope,omitempty"`
	ContextUsage   *ContextUsage `json:"contextUsage"`
	LifetimeCostUsd float64      `json:"lifetimeCostUsd"`
	UsageBreakdown map[string]any `json:"usageBreakdown,omitempty"`
}

// CommandInfo is a discoverable command shown in slash autocomplete.
type CommandInfo struct {
	Name             string `json:"name"`
	Description      string `json:"description"`
	HasArgCompletions bool   `json:"hasArgCompletions"`
	Source           string `json:"source,omitempty"`
}

// AutocompleteItem is one completion choice.
type AutocompleteItem struct {
	Value       string `json:"value"`
	Label       string `json:"label"`
	Description string `json:"description,omitempty"`
}

// ExtensionUIRequest is a pending extension dialog.
type ExtensionUIRequest struct {
	RequestID string         `json:"requestId"`
	Method    string         `json:"method"`
	Fields    map[string]any `json:"fields"`
}
