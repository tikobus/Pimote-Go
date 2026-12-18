// Package tree maps pi's session tree structure into Pimote's wire tree nodes.
package tree

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"pimote/internal/jsonutil"
	"pimote/internal/protocol"
)

const previewMaxChars = 200

func truncatePreview(value string) string {
	return jsonutil.TrimPreview(value)
}

func textFromEntryContent(content any, separator string) string {
	if s, ok := content.(string); ok {
		return s
	}
	blocks, ok := content.([]any)
	if !ok {
		return ""
	}
	texts := make([]string, 0, len(blocks))
	for _, raw := range blocks {
		block, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if jsonutil.Str(block, "type") != "text" {
			continue
		}
		if text, ok := jsonutil.String(block, "text"); ok {
			texts = append(texts, text)
		}
	}
	return strings.Join(texts, separator)
}

func messageForEntry(entry map[string]any) map[string]any {
	msg, _ := jsonutil.Map(entry["message"])
	return msg
}

func conversationTextForEntry(entry map[string]any) (string, bool) {
	if jsonutil.Str(entry, "type") != "message" {
		return "", false
	}
	msg := messageForEntry(entry)
	role := jsonutil.Str(msg, "role")
	if role != "user" && role != "assistant" {
		return "", false
	}
	return textFromEntryContent(msg["content"], "\n\n"), true
}

func previewForEntry(entry map[string]any) string {
	entryType := jsonutil.Str(entry, "type")
	switch entryType {
	case "message":
		msg := messageForEntry(entry)
		text := textFromEntryContent(msg["content"], "\n")
		if text == "" {
			text = entryType
		}
		return truncatePreview(text)
	case "custom_message":
		text := textFromEntryContent(entry["content"], "\n")
		if text == "" {
			text = entryType
		}
		return truncatePreview(text)
	case "compaction", "branch_summary":
		summary := jsonutil.Str(entry, "summary")
		if summary == "" {
			summary = entryType
		}
		return truncatePreview(summary)
	case "context_edit":
		if entry["replacement"] == nil {
			return "prompt message omitted"
		}
		return "prompt message edited"
	default:
		return entryType
	}
}

func mapNode(node map[string]any) protocol.PimoteTreeNode {
	entry, _ := jsonutil.Map(node["entry"])
	entryID := jsonutil.Str(entry, "id")
	entryType := jsonutil.Str(entry, "type")
	timestamp, ok := jsonutil.String(entry, "timestamp")
	if !ok {
		timestamp = time.Unix(0, 0).UTC().Format("2006-01-02T15:04:05.000Z")
	}
	out := protocol.PimoteTreeNode{
		ID:        entryID,
		Type:      entryType,
		Preview:   previewForEntry(entry),
		Timestamp: timestamp,
		Children:  []protocol.PimoteTreeNode{},
	}
	if entryType == "message" {
		msg := messageForEntry(entry)
		if role, ok := jsonutil.String(msg, "role"); ok {
			out.Role = &role
		}
	} else if role, ok := jsonutil.String(entry, "role"); ok {
		out.Role = &role
	}
	if customType, ok := jsonutil.String(entry, "customType"); ok {
		out.CustomType = &customType
	}
	if conversationText, ok := conversationTextForEntry(entry); ok {
		out.ConversationText = &conversationText
	}
	if label, ok := jsonutil.String(node, "label"); ok {
		out.Label = &label
	}
	if labelTimestamp, ok := jsonutil.String(node, "labelTimestamp"); ok {
		out.LabelTimestamp = &labelTimestamp
	}
	children, _ := jsonutil.Slice(node["children"])
	for _, rawChild := range children {
		childNode, ok := jsonutil.Map(rawChild)
		if !ok {
			continue
		}
		out.Children = append(out.Children, mapNode(childNode))
	}
	return out
}

// ParseRPC parses a pi get_tree response payload ({tree, leafId}) and maps nodes.
func ParseRPC(data []byte) (protocol.GetTreeResponseData, error) {
	var raw struct {
		Tree   []map[string]any `json:"tree"`
		LeafID *string          `json:"leafId"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return protocol.GetTreeResponseData{}, fmt.Errorf("decode tree: %w", err)
	}
	nodes := make([]protocol.PimoteTreeNode, 0, len(raw.Tree))
	for _, node := range raw.Tree {
		nodes = append(nodes, mapNode(node))
	}
	return protocol.GetTreeResponseData{Tree: nodes, CurrentLeafID: raw.LeafID}, nil
}
