package pi

import (
	"context"
	"encoding/json"
	"fmt"
)

// Image is pi's ImageContent shape.
type Image struct {
	Type     string `json:"type"`
	Data     string `json:"data"`
	MimeType string `json:"mimeType"`
}

// ModelCost is per-million-token pricing.
type ModelCost struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cacheRead"`
	CacheWrite float64 `json:"cacheWrite"`
}

// Model is pi's full model definition.
type Model struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	API           string    `json:"api,omitempty"`
	Provider      string    `json:"provider"`
	BaseURL       string    `json:"baseUrl,omitempty"`
	Reasoning     bool      `json:"reasoning"`
	Input         []string  `json:"input,omitempty"`
	ContextWindow int       `json:"contextWindow"`
	MaxTokens     int       `json:"maxTokens"`
	Cost          ModelCost `json:"cost"`
}

// State is the get_state response payload.
type State struct {
	Model                 *Model `json:"model"`
	ThinkingLevel         string `json:"thinkingLevel"`
	IsStreaming           bool   `json:"isStreaming"`
	IsCompacting          bool   `json:"isCompacting"`
	SteeringMode          string `json:"steeringMode"`
	FollowUpMode          string `json:"followUpMode"`
	SessionFile           string `json:"sessionFile"`
	SessionID             string `json:"sessionId"`
	SessionName           string `json:"sessionName"`
	AutoCompactionEnabled bool   `json:"autoCompactionEnabled"`
	MessageCount          int    `json:"messageCount"`
	PendingMessageCount   int    `json:"pendingMessageCount"`
}

// ContextUsage is the session stats context window block.
type ContextUsage struct {
	Tokens        *int     `json:"tokens"`
	ContextWindow int      `json:"contextWindow"`
	Percent       *float64 `json:"percent"`
}

// TokenTotals is the session stats token block.
type TokenTotals struct {
	Input      int `json:"input"`
	Output     int `json:"output"`
	CacheRead  int `json:"cacheRead"`
	CacheWrite int `json:"cacheWrite"`
	Total      int `json:"total"`
}

// SessionStats is the get_session_stats response payload.
type SessionStats struct {
	SessionFile      string        `json:"sessionFile"`
	SessionID        string        `json:"sessionId"`
	UserMessages     int           `json:"userMessages"`
	AssistantMessages int          `json:"assistantMessages"`
	ToolCalls        int           `json:"toolCalls"`
	ToolResults      int           `json:"toolResults"`
	TotalMessages    int           `json:"totalMessages"`
	Tokens           TokenTotals   `json:"tokens"`
	Cost             float64       `json:"cost"`
	ContextUsage     *ContextUsage `json:"contextUsage"`
}

// Command is one discoverable pi command.
type Command struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Source      string `json:"source"`
}

// PromptResult is the prompt/steer/follow_up response payload.
type PromptResult struct {
	Disposition string `json:"disposition"`
}

// QueueResult is the clear_queue response payload.
type QueueResult struct {
	Steering []string `json:"steering"`
	FollowUp []string `json:"followUp"`
}

// BashResult is the bash response payload.
type BashResult struct {
	Output         string `json:"output"`
	ExitCode       *int   `json:"exitCode,omitempty"`
	Cancelled      bool   `json:"cancelled"`
	Truncated      bool   `json:"truncated"`
	FullOutputPath string `json:"fullOutputPath,omitempty"`
}

// SwitchResult is the new_session/switch_session response payload.
type SwitchResult struct {
	Cancelled bool `json:"cancelled"`
}

// ForkResult is the fork response payload.
type ForkResult struct {
	Text      string `json:"text"`
	Cancelled bool   `json:"cancelled"`
}

// CycleModelResult is the cycle_model response payload.
type CycleModelResult struct {
	Model         *Model `json:"model"`
	ThinkingLevel string `json:"thinkingLevel"`
	IsScoped      bool   `json:"isScoped"`
}

// CycleThinkingResult is the cycle_thinking_level response payload.
type CycleThinkingResult struct {
	Level string `json:"level"`
}

// EntriesResult is the get_entries response payload.
type EntriesResult struct {
	Entries []json.RawMessage `json:"entries"`
	LeafID  *string           `json:"leafId"`
}

// CallTyped invokes a command and decodes its data payload into T.
func CallTyped[T any](c *Client, ctx context.Context, commandType string, fields map[string]any) (T, error) {
	var zero T
	data, err := c.Call(ctx, commandType, fields)
	if err != nil {
		return zero, err
	}
	if len(data) == 0 || string(data) == "null" {
		return zero, nil
	}
	var out T
	if err := json.Unmarshal(data, &out); err != nil {
		return zero, fmt.Errorf("decode %s response: %w", commandType, err)
	}
	return out, nil
}

func (c *Client) GetState(ctx context.Context) (State, error) {
	return CallTyped[State](c, ctx, "get_state", nil)
}

func (c *Client) GetMessages(ctx context.Context) ([]json.RawMessage, error) {
	res, err := CallTyped[struct {
		Messages []json.RawMessage `json:"messages"`
	}](c, ctx, "get_messages", nil)
	if err != nil {
		return nil, err
	}
	if res.Messages == nil {
		return []json.RawMessage{}, nil
	}
	return res.Messages, nil
}

func (c *Client) GetSessionStats(ctx context.Context) (SessionStats, error) {
	return CallTyped[SessionStats](c, ctx, "get_session_stats", nil)
}

func (c *Client) GetAvailableModels(ctx context.Context) ([]Model, error) {
	res, err := CallTyped[struct {
		Models []Model `json:"models"`
	}](c, ctx, "get_available_models", nil)
	if err != nil {
		return nil, err
	}
	if res.Models == nil {
		return []Model{}, nil
	}
	return res.Models, nil
}

func (c *Client) GetAvailableThinkingLevels(ctx context.Context) ([]string, error) {
	res, err := CallTyped[struct {
		Levels []string `json:"levels"`
	}](c, ctx, "get_available_thinking_levels", nil)
	if err != nil {
		return nil, err
	}
	if res.Levels == nil {
		return []string{}, nil
	}
	return res.Levels, nil
}

func (c *Client) GetCommands(ctx context.Context) ([]Command, error) {
	res, err := CallTyped[struct {
		Commands []Command `json:"commands"`
	}](c, ctx, "get_commands", nil)
	if err != nil {
		return nil, err
	}
	if res.Commands == nil {
		return []Command{}, nil
	}
	return res.Commands, nil
}

func (c *Client) GetTree(ctx context.Context) (json.RawMessage, error) {
	return c.Call(ctx, "get_tree", nil)
}

func (c *Client) GetEntries(ctx context.Context, since string) (EntriesResult, error) {
	fields := map[string]any{}
	if since != "" {
		fields["since"] = since
	}
	res, err := CallTyped[EntriesResult](c, ctx, "get_entries", fields)
	if err != nil {
		return EntriesResult{}, err
	}
	if res.Entries == nil {
		res.Entries = []json.RawMessage{}
	}
	return res, nil
}

func (c *Client) Prompt(ctx context.Context, message string, images []Image, streamingBehavior string) (PromptResult, error) {
	fields := map[string]any{"message": message}
	if len(images) > 0 {
		fields["images"] = images
	}
	if streamingBehavior != "" {
		fields["streamingBehavior"] = streamingBehavior
	}
	return CallTyped[PromptResult](c, ctx, "prompt", fields)
}

func (c *Client) Steer(ctx context.Context, message string, images []Image) (PromptResult, error) {
	fields := map[string]any{"message": message}
	if len(images) > 0 {
		fields["images"] = images
	}
	return CallTyped[PromptResult](c, ctx, "steer", fields)
}

func (c *Client) FollowUp(ctx context.Context, message string, images []Image) (PromptResult, error) {
	fields := map[string]any{"message": message}
	if len(images) > 0 {
		fields["images"] = images
	}
	return CallTyped[PromptResult](c, ctx, "follow_up", fields)
}

func (c *Client) Abort(ctx context.Context) error {
	_, err := c.Call(ctx, "abort", nil)
	return err
}

func (c *Client) ClearQueue(ctx context.Context) (QueueResult, error) {
	return CallTyped[QueueResult](c, ctx, "clear_queue", nil)
}

func (c *Client) Bash(ctx context.Context, command string, excludeFromContext bool) (BashResult, error) {
	fields := map[string]any{"command": command}
	if excludeFromContext {
		fields["excludeFromContext"] = true
	}
	return CallTyped[BashResult](c, ctx, "bash", fields)
}

func (c *Client) AbortBash(ctx context.Context) error {
	_, err := c.Call(ctx, "abort_bash", nil)
	return err
}

func (c *Client) SetModel(ctx context.Context, provider, modelID string) (*Model, error) {
	data, err := c.Call(ctx, "set_model", map[string]any{"provider": provider, "modelId": modelID})
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || string(data) == "null" {
		return nil, nil
	}
	var m Model
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("decode set_model response: %w", err)
	}
	return &m, nil
}

func (c *Client) CycleModel(ctx context.Context) (*CycleModelResult, error) {
	data, err := c.Call(ctx, "cycle_model", nil)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || string(data) == "null" {
		return nil, nil
	}
	var res CycleModelResult
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *Client) SetThinkingLevel(ctx context.Context, level string) error {
	_, err := c.Call(ctx, "set_thinking_level", map[string]any{"level": level})
	return err
}

func (c *Client) CycleThinkingLevel(ctx context.Context) (*CycleThinkingResult, error) {
	data, err := c.Call(ctx, "cycle_thinking_level", nil)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || string(data) == "null" {
		return nil, nil
	}
	var res CycleThinkingResult
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *Client) Compact(ctx context.Context, customInstructions string) (json.RawMessage, error) {
	fields := map[string]any{}
	if customInstructions != "" {
		fields["customInstructions"] = customInstructions
	}
	return c.Call(ctx, "compact", fields)
}

func (c *Client) SetAutoCompaction(ctx context.Context, enabled bool) error {
	_, err := c.Call(ctx, "set_auto_compaction", map[string]any{"enabled": enabled})
	return err
}

func (c *Client) NewSession(ctx context.Context) (SwitchResult, error) {
	return CallTyped[SwitchResult](c, ctx, "new_session", nil)
}

func (c *Client) SwitchSession(ctx context.Context, sessionPath string) (SwitchResult, error) {
	return CallTyped[SwitchResult](c, ctx, "switch_session", map[string]any{"sessionPath": sessionPath})
}

func (c *Client) Fork(ctx context.Context, entryID string) (ForkResult, error) {
	return CallTyped[ForkResult](c, ctx, "fork", map[string]any{"entryId": entryID})
}

func (c *Client) SetSessionName(ctx context.Context, name string) error {
	_, err := c.Call(ctx, "set_session_name", map[string]any{"name": name})
	return err
}

// RespondUI sends an extension_ui_response for a dialog request.
func (c *Client) RespondUI(requestID string, fields map[string]any) error {
	payload := map[string]any{
		"type": "extension_ui_response",
		"id":   requestID,
	}
	for k, v := range fields {
		if k == "type" || k == "id" {
			continue
		}
		payload[k] = v
	}
	return c.Send(payload)
}
