package server

import (
	"encoding/json"
	"strings"
)

const (
	maxPromptFrameBytes      = 9 * 1024 * 1024
	maxChatControlFrameBytes = 4096
	maxChatContentBytes      = 8 * 1024 * 1024
	maxChatTextBytes         = 32 * 1024
	maxChatImages            = 8
	maxRotationActionBytes   = 64 * 1024
)

func isChatCommand(typ string) bool {
	switch typ {
	case "submit_chat_message", "recall_chat_message", "set_chat_hold", "set_chat_typing", "run_chat_now":
		return true
	}
	return false
}

func isPromptFrameCommand(typ string) bool {
	switch typ {
	case "prompt", "steer", "follow_up", "submit_chat_message",
		"subagent_submit_chat_message", "subagent_prompt", "subagent_steer", "subagent_follow_up":
		return true
	}
	return false
}

func isChatControlCommand(typ string) bool {
	switch typ {
	case "recall_chat_message", "set_chat_hold", "set_chat_typing", "run_chat_now":
		return true
	}
	return false
}

func (s *Server) handleMessage(c *Client, raw string) {
	var cmd map[string]any
	if err := json.Unmarshal([]byte(raw), &cmd); err != nil {
		c.sendResponse("", false, nil, "Invalid JSON")
		return
	}
	id, _ := cmd["id"].(string)
	typ, _ := cmd["type"].(string)
	if strings.TrimSpace(typ) == "" {
		c.sendResponse(id, false, nil, "Invalid command")
		return
	}
	rawBytes := len(raw)
	if typ == "rotation_action" && rawBytes > maxRotationActionBytes {
		c.sendResponse(id, false, nil, "Rotation action is too large")
		return
	}
	if isPromptFrameCommand(typ) && rawBytes > maxPromptFrameBytes {
		c.sendResponse(id, false, nil, "Prompt command is too large")
		return
	}
	if isChatControlCommand(typ) && rawBytes > maxChatControlFrameBytes {
		c.sendResponse(id, false, nil, "Chat command is too large")
		return
	}
	if err := s.dispatch(c, id, typ, cmd); err != nil {
		var data any
		if provider, ok := err.(interface{ ResponseData() any }); ok {
			data = provider.ResponseData()
		}
		c.sendResponse(id, false, data, err.Error())
	}
}

type responseDataError struct {
	message string
	data    any
}

func (e *responseDataError) Error() string { return e.message }

// ResponseData returns the response data carried by a failed command.
func (e *responseDataError) ResponseData() any { return e.data }
