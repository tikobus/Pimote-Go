package protocol

const (
	MaxImageBase64Length       = 4 * 1024 * 1024
	ImageTooLargePlaceholder   = "[Image omitted: exceeds the 4 MiB display limit]"
	MaxPromptImageBase64Length = 2 * MaxImageBase64Length
)

// ImageContent is an image reference carried in transcript messages.
type ImageContent struct {
	URL      string `json:"url,omitempty"`
	MimeType string `json:"mimeType"`
	Data     string `json:"data,omitempty"`
}

// UsageCost is the USD cost breakdown of a provider usage snapshot.
type UsageCost struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cacheRead"`
	CacheWrite float64 `json:"cacheWrite"`
	Total      float64 `json:"total"`
}

// Usage is the provider usage reported for one assistant response or tool result.
type Usage struct {
	Input        float64   `json:"input"`
	Output       float64   `json:"output"`
	CacheRead    float64   `json:"cacheRead"`
	CacheWrite   float64   `json:"cacheWrite"`
	TotalTokens  float64   `json:"totalTokens"`
	CacheWrite1h *float64  `json:"cacheWrite1h,omitempty"`
	Reasoning    *float64  `json:"reasoning,omitempty"`
	Cost         UsageCost `json:"cost"`
}

// UsageTotals is a token/cost rollup.
type UsageTotals struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cacheRead"`
	CacheWrite float64 `json:"cacheWrite"`
	Total      float64 `json:"total"`
}

// UsageBreakdown is a category token and cost rollup.
type UsageBreakdown struct {
	Tokens UsageTotals `json:"tokens"`
	Cost   struct {
		Input      float64 `json:"input"`
		Output     float64 `json:"output"`
		CacheRead  float64 `json:"cacheRead"`
		CacheWrite float64 `json:"cacheWrite"`
	} `json:"cost"`
}

// MessageContent is one content block of a mapped agent message.
type MessageContent struct {
	Type         string         `json:"type"`
	Text         string         `json:"text,omitempty"`
	ToolCallID   string         `json:"toolCallId,omitempty"`
	ToolName     string         `json:"toolName,omitempty"`
	Args         any            `json:"args,omitempty"`
	Result       any            `json:"result,omitempty"`
	Data         any            `json:"data,omitempty"`
	IsError      bool           `json:"isError,omitempty"`
	DurationMs   *float64       `json:"durationMs,omitempty"`
	Images       []ImageContent `json:"images,omitempty"`
	Image        *ImageContent  `json:"image,omitempty"`
	Streaming    bool           `json:"streaming,omitempty"`
	Presentation any            `json:"presentation,omitempty"`
}

// AgentMessage is the wire shape of a mapped pi agent message.
type AgentMessage struct {
	Deferred           bool             `json:"deferred,omitempty"`
	Role               string           `json:"role"`
	Content            []MessageContent `json:"content"`
	EntryID            string           `json:"entryId,omitempty"`
	CreatedAtMs        *int64           `json:"createdAtMs,omitempty"`
	SubmissionID       string           `json:"submissionId,omitempty"`
	Username           string           `json:"username,omitempty"`
	CustomType         string           `json:"customType,omitempty"`
	Details            any              `json:"details,omitempty"`
	Presentations      any              `json:"presentations,omitempty"`
	Display            *bool            `json:"display,omitempty"`
	FromEntry          bool             `json:"fromEntry,omitempty"`
	Aborted            bool             `json:"aborted,omitempty"`
	ErrorMessage       string           `json:"errorMessage,omitempty"`
	Usage              *Usage           `json:"usage,omitempty"`
	Sections           map[string]any   `json:"sections,omitempty"`
	Command            string           `json:"command,omitempty"`
	Output             string           `json:"output,omitempty"`
	ExitCode           *int             `json:"exitCode,omitempty"`
	Cancelled          bool             `json:"cancelled,omitempty"`
	Truncated          bool             `json:"truncated,omitempty"`
	FullOutputPath     string           `json:"fullOutputPath,omitempty"`
	ExcludeFromContext *bool            `json:"excludeFromContext,omitempty"`
}

// StreamingMessage is the in-flight assistant message carried in snapshots.
type StreamingMessage struct {
	Role          string           `json:"role"`
	Content       []MessageContent `json:"content"`
	Usage         *Usage           `json:"usage,omitempty"`
	CustomType    string           `json:"customType,omitempty"`
	Details       any              `json:"details,omitempty"`
	Presentations any              `json:"presentations,omitempty"`
	Display       *bool            `json:"display,omitempty"`
}
