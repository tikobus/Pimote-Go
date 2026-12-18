// Package transcript implements Pimote's windowed, lightweight transcript history.
package transcript

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"pimote/internal/jsonutil"
	"pimote/internal/mapping"
	"pimote/internal/protocol"
)

// Visible reports whether a custom entry type has a registered renderer.
type Visible func(customType string) bool

// Annotate optionally adjusts projected messages.
type Annotate func(messages []protocol.AgentMessage, liveTail bool) []protocol.AgentMessage

type Item struct {
	Position int
	Entry    map[string]any
	Ref      protocol.TranscriptEntry
	Role     string
}

type Row struct {
	LiveTail bool
	Head     *Item
	Items    []*Item
}

type grouped struct {
	Rows            []*Row
	Items           []*Item
	LatestAssistant *Row
}

type History struct {
	Entries  []map[string]any
	ByID     map[string]map[string]any
	LeafID   *string
	Mapper   *mapping.Mapper
	Visible  Visible
	Annotate Annotate
}

func New(entries []map[string]any, leafID *string, mapper *mapping.Mapper, visible Visible) *History {
	if visible == nil {
		visible = func(string) bool { return true }
	}
	h := &History{Mapper: mapper, Visible: visible}
	h.SetEntries(entries, leafID)
	return h
}

func (h *History) SetEntries(entries []map[string]any, leafID *string) {
	h.Entries = entries
	h.ByID = make(map[string]map[string]any, len(entries))
	for _, entry := range entries {
		if id, ok := jsonutil.String(entry, "id"); ok {
			h.ByID[id] = entry
		}
	}
	h.LeafID = leafID
}

func (h *History) GetEntry(id string) map[string]any {
	if h.ByID == nil {
		return nil
	}
	return h.ByID[id]
}

// Branch returns the root-to-leaf path for leafID (defaults to history leaf).
func (h *History) Branch(leafID *string) ([]map[string]any, error) {
	leaf := leafID
	if leaf == nil {
		leaf = h.LeafID
	}
	if leaf != nil && h.GetEntry(*leaf) == nil {
		return nil, errors.New("Unknown transcript leaf")
	}
	if leaf == nil {
		return []map[string]any{}, nil
	}
	path := []map[string]any{}
	current := h.GetEntry(*leaf)
	for current != nil {
		path = append(path, current)
		parentID, ok := jsonutil.String(current, "parentId")
		if !ok || parentID == "" {
			break
		}
		current = h.GetEntry(parentID)
	}
	for i, j := 0, len(path)-1; i < j; i, j = i+1, j-1 {
		path[i], path[j] = path[j], path[i]
	}
	return path, nil
}

func visibleRole(entry map[string]any, visible Visible, basePrompt map[string]any) string {
	entryType := jsonutil.Str(entry, "type")
	switch entryType {
	case "message":
		if basePrompt != nil && entry["id"] == basePrompt["id"] {
			return ""
		}
		msg, _ := jsonutil.Map(entry["message"])
		role := jsonutil.Str(msg, "role")
		if role == "custom" && !jsonutil.Bool(msg, "display") {
			return ""
		}
		return role
	case "custom_message":
		if jsonutil.Bool(entry, "display") {
			return "custom"
		}
		return ""
	case "custom":
		customType := jsonutil.Str(entry, "customType")
		if customType == ChatPostHandled || customType == ChatPostRewound || customType == ChatShared {
			return ""
		}
		if visible != nil && visible(customType) {
			return "custom"
		}
		return ""
	case "compaction":
		return "compactionSummary"
	case "branch_summary":
		if jsonutil.Str(entry, "summary") != "" {
			return "branchSummary"
		}
		return ""
	default:
		return ""
	}
}

func groupBranch(branch []map[string]any, visible Visible) *grouped {
	var basePrompt map[string]any
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") == "message" {
			if msg, ok := jsonutil.Map(entry["message"]); ok && jsonutil.Str(msg, "role") == "system" {
				basePrompt = entry
				break
			}
		}
	}
	rewound := rewoundPostIds(branch)
	posts := map[string]*Item{}
	pendingCalls := map[string]*Row{}
	var latestAssistant *Row
	rows := []*Row{}
	items := []*Item{}
	lastRow := func() *Row {
		if len(rows) == 0 {
			return nil
		}
		return rows[len(rows)-1]
	}
	for _, entry := range branch {
		id := jsonutil.Str(entry, "id")
		entryType := jsonutil.Str(entry, "type")
		var parentID *string
		if raw, ok := entry["parentId"]; ok {
			if s, ok := raw.(string); ok {
				parentID = &s
			}
		}
		ref := protocol.TranscriptEntry{ID: id, ParentID: parentID, Type: entryType}
		item := &Item{Position: len(items), Entry: entry, Ref: ref}
		items = append(items, item)
		var msg map[string]any
		msgRole := ""
		if entryType == "message" {
			msg, _ = jsonutil.Map(entry["message"])
			msgRole = jsonutil.Str(msg, "role")
		}
		if entryType == "message" && msgRole == "assistant" {
			latestAssistant = nil
			pendingCalls = map[string]*Row{}
		}
		isMessageRole := entryType == "message" && (msgRole == "assistant" || msgRole == "user" || msgRole == "toolResult" || msgRole == "system" || msgRole == "custom")
		if isMessageRole {
			content, hasContent := msg["content"]
			missing := !hasContent || content == nil
			if !missing && msgRole == "assistant" {
				if _, isArr := content.([]any); !isArr {
					missing = true
				}
			}
			if missing {
				if row := lastRow(); row != nil {
					row.Items = append(row.Items, item)
				}
				continue
			}
		}
		if entryType == "custom" && jsonutil.Str(entry, "customType") == ChatPostType {
			if post := readChatPost(entry); post != nil && !rewound[post.Submission.ID] {
				posts[post.Submission.ID] = item
				item.Role = "user"
			}
		} else if entryType == "message" && msgRole == "toolResult" {
			toolCallID := jsonutil.Str(msg, "toolCallId")
			if owner := pendingCalls[toolCallID]; owner != nil {
				delete(pendingCalls, toolCallID)
				item.Ref.OwnerEntryID = owner.Head.Ref.ID
				item.Role = "toolResult"
				owner.Items = append(owner.Items, item)
				continue
			}
		} else if entryType == "message" && msgRole == "user" && entry["submission"] != nil {
			if sub, ok := jsonutil.Map(entry["submission"]); ok {
				if subID, ok := jsonutil.String(sub, "id"); ok {
					if post := posts[subID]; post != nil {
						post.Ref.ActionEntryID = id
						item.Ref.OwnerEntryID = post.Ref.ID
					} else {
						item.Role = "user"
					}
				} else {
					item.Role = "user"
				}
			} else {
				item.Role = "user"
			}
		} else {
			item.Role = visibleRole(entry, visible, basePrompt)
		}
		if item.Role == "" {
			if row := lastRow(); row != nil {
				row.Items = append(row.Items, item)
			}
			continue
		}
		item.Ref.Visible = true
		rowItems := []*Item{item}
		if len(rows) == 0 {
			rowItems = append([]*Item{}, items...)
		}
		row := &Row{Head: item, Items: rowItems}
		rows = append(rows, row)
		if entryType == "message" && msgRole == "assistant" {
			latestAssistant = row
			if content, ok := msg["content"].([]any); ok {
				for _, rawBlock := range content {
					block, ok := rawBlock.(map[string]any)
					if !ok || jsonutil.Str(block, "type") != "toolCall" {
						continue
					}
					if callID, ok := jsonutil.String(block, "id"); ok {
						pendingCalls[callID] = row
					}
				}
			}
		}
	}
	return &grouped{Rows: rows, Items: items, LatestAssistant: latestAssistant}
}

func (h *History) path(leafID *string, isExplicit bool) (*grouped, error) {
	leaf := leafID
	if !isExplicit {
		leaf = h.LeafID
	}
	if leaf != nil && h.GetEntry(*leaf) == nil {
		return nil, errors.New("Unknown transcript leaf")
	}
	branch, err := h.Branch(leaf)
	if err != nil {
		return nil, err
	}
	groupedBranch := groupBranch(branch, h.Visible)
	if h.Annotate != nil && groupedBranch.LatestAssistant != nil {
		sameLeaf := (leaf == nil && h.LeafID == nil) || (leaf != nil && h.LeafID != nil && *leaf == *h.LeafID)
		if sameLeaf {
			groupedBranch.LatestAssistant.LiveTail = true
		}
	}
	return groupedBranch, nil
}

func (h *History) messageFor(item *Item) (protocol.AgentMessage, error) {
	entry := item.Entry
	entryID := jsonutil.Str(entry, "id")
	if jsonutil.Str(entry, "type") == "custom" {
		if post := readChatPost(entry); post != nil {
			mapped := h.Mapper.MapAgentMessage(userMessageForPost(post))
			mapped.EntryID = entryID
			mapped.SubmissionID = post.Submission.ID
			mapped.Username = post.Submission.Username
			return mapped, nil
		}
		return h.Mapper.MapCustomEntry(entry), nil
	}
	candidates := mapping.EntryToContextMessages(entry)
	var chosen map[string]any
	for _, candidate := range candidates {
		if jsonutil.Str(candidate, "role") == item.Role {
			chosen = candidate
			break
		}
	}
	if chosen == nil {
		return protocol.AgentMessage{}, fmt.Errorf("No transcript message for %s", entryID)
	}
	mapped := h.Mapper.MapAgentMessage(chosen)
	mapped.EntryID = entryID
	if jsonutil.Str(entry, "type") == "message" && item.Role == "user" {
		if sub, ok := jsonutil.Map(entry["submission"]); ok {
			if subID, ok := jsonutil.String(sub, "id"); ok {
				mapped.SubmissionID = subID
			}
			if username, ok := jsonutil.String(sub, "username"); ok {
				mapped.Username = username
			}
		}
	}
	return mapped, nil
}

func (h *History) projectRow(row *Row, include func(string) bool, light bool) {
	selected := make([]*Item, 0, len(row.Items))
	for _, item := range row.Items {
		if item.Role != "" && include(item.Ref.ID) {
			selected = append(selected, item)
		}
	}
	if len(selected) == 0 {
		return
	}
	source := selected
	if h.Annotate != nil {
		source = make([]*Item, 0, len(row.Items))
		for _, item := range row.Items {
			if item.Role != "" {
				source = append(source, item)
			}
		}
	}
	messages := make([]protocol.AgentMessage, 0, len(source))
	for _, item := range source {
		mapped, err := h.messageFor(item)
		if err != nil {
			mapped = protocol.AgentMessage{Role: item.Role, Content: []protocol.MessageContent{}}
		}
		messages = append(messages, mapped)
	}
	projected := messages
	if h.Annotate != nil {
		projected = h.Annotate(messages, row.LiveTail)
	}
	for index, item := range source {
		if !include(item.Ref.ID) || index >= len(projected) {
			continue
		}
		message := projected[index]
		if light {
			message = LightMessage(message)
		}
		item.Ref.Message = &message
	}
}

func locate(branch *grouped, anchor protocol.TranscriptAnchor) (int, string, error) {
	rows, items := branch.Rows, branch.Items
	if anchor.Kind == "tail" {
		return len(rows) - 1, "", nil
	}
	var target *Item
	for _, item := range items {
		if item.Ref.ID == anchor.EntryID {
			target = item
			break
		}
	}
	if anchor.EntryID != "" && target == nil {
		return 0, "", errors.New("Transcript anchor is not on the requested branch")
	}
	owner := ""
	if target != nil {
		if target.Ref.OwnerEntryID != "" {
			owner = target.Ref.OwnerEntryID
		} else {
			owner = target.Ref.ID
		}
	}
	position := len(rows)
	if target != nil {
		position = -1
		for i, row := range rows {
			if row.Head.Ref.ID == owner {
				position = i
				break
			}
		}
	}
	if position < 0 {
		position = 0
		for _, item := range items {
			if item == target {
				break
			}
			if item.Ref.Visible {
				position++
			}
		}
		if anchor.Kind == "after" {
			return position, "", nil
		}
		if anchor.Kind == "around" && position > len(rows)-1 {
			position = len(rows) - 1
		}
	}
	if anchor.Kind == "before" || anchor.Kind == "after" {
		if anchor.Kind == "before" {
			return position - 1, "", nil
		}
		return position + 1, "", nil
	}
	if anchor.Kind == "previous" {
		position--
		for position >= 0 && rows[position].Head.Role != anchor.Role {
			position--
		}
	}
	var anchorID string
	if position >= 0 && position < len(rows) {
		anchorID = rows[position].Head.Ref.ID
	}
	return position, anchorID, nil
}

func jsonLen(v any) int {
	encoded, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(encoded)
}

// Window returns a page of transcript entries around the requested anchor.
func (h *History) Window(query protocol.TranscriptQuery) (protocol.TranscriptWindow, error) {
	explicit := query.LeafID != ""
	var leaf *string
	if explicit {
		leaf = &query.LeafID
	}
	branch, err := h.path(leaf, explicit)
	if err != nil {
		return protocol.TranscriptWindow{}, err
	}
	rows, items := branch.Rows, branch.Items
	index, anchorID, err := locate(branch, query.Anchor)
	if err != nil {
		return protocol.TranscriptWindow{}, err
	}
	known := map[string]bool{}
	for _, id := range query.KnownEntryIDs {
		known[id] = true
	}
	first := len(items)
	last := -1
	bytesTotal := 0
	start := index
	end := index
	count := query.Count
	maxBytes := query.MaxBytes
	if maxBytes == 0 {
		maxBytes = 256 * 1024
	}
	for i := 0; i < count; i++ {
		forward := query.Anchor.Kind == "after" || (query.Anchor.Kind == "around" && (start == 0 || (end < len(rows)-1 && i%2 == 0)))
		var next int
		if i == 0 {
			next = index
		} else if forward {
			next = end + 1
		} else {
			next = start - 1
		}
		if next < 0 || next >= len(rows) {
			break
		}
		row := rows[next]
		rowStart := row.Items[0].Position
		rowEnd := rowStart
		if len(row.Items) > 0 {
			rowEnd = row.Items[len(row.Items)-1].Position
		}
		left := rowStart
		if i != 0 {
			left = minInt(rowStart, first)
		}
		right := rowEnd
		if i != 0 {
			right = maxInt(rowEnd, last)
		}
		for p := left; p < first && p <= right; p++ {
			bytesTotal += jsonLen(items[p].Ref) + 1
		}
		if i > 0 {
			for p := last + 1; p <= right; p++ {
				if p >= 0 && p < len(items) {
					bytesTotal += jsonLen(items[p].Ref) + 1
				}
			}
		}
		h.projectRow(row, func(id string) bool { return !known[id] }, true)
		for _, item := range row.Items {
			if item.Ref.Message != nil {
				bytesTotal += jsonLen(item.Ref.Message) + 11
			}
		}
		if i > 0 && bytesTotal > maxBytes {
			for _, item := range row.Items {
				item.Ref.Message = nil
			}
			break
		}
		start = minInt(start, next)
		end = maxInt(end, next)
		first = left
		last = right
	}
	entries := []protocol.TranscriptEntry{}
	if len(rows) > 0 && last >= 0 && first >= 0 && last+1 <= len(items) && first <= last+1 {
		for _, item := range items[first : last+1] {
			entries = append(entries, item.Ref)
		}
	} else if len(rows) == 0 {
		for _, item := range items {
			entries = append(entries, item.Ref)
		}
	}
	window := protocol.TranscriptWindow{
		Entries:  entries,
		HasOlder: start > 0,
		HasNewer: end < len(rows)-1,
		AnchorID: anchorID,
	}
	if start >= 0 && start < len(rows) {
		window.FirstID = rows[start].Head.Ref.ID
	}
	if end >= 0 && end < len(rows) {
		window.LastID = rows[end].Head.Ref.ID
	}
	return window, nil
}

// Content refills full message bodies for the requested entry ids.
func (h *History) Content(entryIDs []string, leafID *string, leafExplicit bool) (protocol.TranscriptWindow, error) {
	branch, err := h.path(leafID, leafExplicit)
	if err != nil {
		return protocol.TranscriptWindow{}, err
	}
	rows, items := branch.Rows, branch.Items
	ids := map[string]bool{}
	for _, id := range entryIDs {
		ids[id] = true
	}
	entries := []protocol.TranscriptEntry{}
	for _, item := range items {
		if ids[item.Ref.ID] {
			entries = append(entries, item.Ref)
		}
	}
	if len(entries) != len(ids) {
		if leafExplicit {
			return protocol.TranscriptWindow{}, errors.New("Transcript entry is not on the requested branch")
		}
		found := map[string]bool{}
		for _, entry := range entries {
			found[entry.ID] = true
		}
		for _, id := range entryIDs {
			if found[id] {
				continue
			}
			item := h.itemByID(id)
			if item == nil {
				return protocol.TranscriptWindow{}, errors.New("Unknown transcript entry")
			}
			if item.Role != "" {
				message, err := h.messageFor(item)
				if err == nil {
					item.Ref.Message = &message
				}
			}
			entries = append(entries, item.Ref)
		}
	}
	for _, row := range rows {
		has := false
		for _, item := range row.Items {
			if ids[item.Ref.ID] {
				has = true
				break
			}
		}
		if has {
			h.projectRow(row, func(id string) bool { return ids[id] }, false)
		}
	}
	return protocol.TranscriptWindow{Entries: entries, HasOlder: false, HasNewer: false}, nil
}

func (h *History) itemByID(entryID string) *Item {
	entry := h.GetEntry(entryID)
	if entry == nil {
		return nil
	}
	context := []map[string]any{entry}
	if jsonutil.Str(entry, "type") == "message" {
		msg, _ := jsonutil.Map(entry["message"])
		role := jsonutil.Str(msg, "role")
		submission, _ := jsonutil.Map(entry["submission"])
		needsOwner := role == "toolResult" || (role == "user" && submission != nil) || role == "system"
		parentID, hasParent := jsonutil.String(entry, "parentId")
		seen := map[string]bool{}
		for needsOwner && hasParent && parentID != "" && !seen[parentID] {
			seen[parentID] = true
			parent := h.GetEntry(parentID)
			if parent == nil {
				break
			}
			parentType := jsonutil.Str(parent, "type")
			if role == "toolResult" && parentType == "message" {
				parentMsg, _ := jsonutil.Map(parent["message"])
				if jsonutil.Str(parentMsg, "role") == "assistant" {
					context = append([]map[string]any{parent}, context...)
					break
				}
			}
			if role == "user" && parentType == "custom" {
				if post := readChatPost(parent); post != nil && submission != nil && post.Submission.ID == jsonutil.Str(submission, "id") {
					context = append([]map[string]any{parent}, context...)
					break
				}
			}
			if role == "system" && parentType == "message" {
				parentMsg, _ := jsonutil.Map(parent["message"])
				if jsonutil.Str(parentMsg, "role") == "system" {
					context = append([]map[string]any{parent}, context...)
					break
				}
			}
			next, ok := jsonutil.String(parent, "parentId")
			if !ok || next == "" {
				break
			}
			parentID = next
		}
	}
	group := groupBranch(context, h.Visible)
	if len(group.Items) == 0 {
		return nil
	}
	return group.Items[len(group.Items)-1]
}

func (h *History) ActionTarget(entryID string) string {
	entry := h.GetEntry(entryID)
	if entry == nil || jsonutil.Str(entry, "type") != "custom" || jsonutil.Str(entry, "customType") != ChatPostType {
		return entryID
	}
	branch, err := h.path(nil, false)
	if err != nil {
		return entryID
	}
	for _, item := range branch.Items {
		if item.Ref.ID == entryID && item.Ref.ActionEntryID != "" {
			return item.Ref.ActionEntryID
		}
	}
	return entryID
}

func (h *History) Reference(entryID string) *protocol.TranscriptEntry {
	item := h.itemByID(entryID)
	if item == nil {
		return nil
	}
	ref := item.Ref
	return &ref
}

// ValidateQuery mirrors transcript-request.ts's validation limits.
func ValidateQuery(query *protocol.TranscriptQuery) error {
	if query == nil {
		return errors.New("Invalid transcript request")
	}
	if query.Count <= 0 || query.Count > 200 {
		return errors.New("Invalid transcript request")
	}
	if query.MaxBytes < 0 || query.MaxBytes > 1024*1024 {
		return errors.New("Invalid transcript request")
	}
	if query.LeafID != "" && !ValidID(query.LeafID) {
		return errors.New("Invalid transcript request")
	}
	if len(query.KnownEntryIDs) > 2048 {
		return errors.New("Invalid transcript request")
	}
	for _, id := range query.KnownEntryIDs {
		if !ValidID(id) {
			return errors.New("Invalid transcript request")
		}
	}
	switch query.Anchor.Kind {
	case "tail":
	case "previous":
		if !ValidID(query.Anchor.Role) || (query.Anchor.EntryID != "" && !ValidID(query.Anchor.EntryID)) {
			return errors.New("Invalid transcript request")
		}
	case "before", "after", "around":
		if !ValidID(query.Anchor.EntryID) {
			return errors.New("Invalid transcript request")
		}
	default:
		return errors.New("Invalid transcript request")
	}
	return nil
}

func ValidID(id string) bool {
	return len(id) >= 1 && len(id) <= 256
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// SortedIDs is a small helper for deterministic diagnostics.
func SortedIDs(ids map[string]bool) []string {
	out := make([]string, 0, len(ids))
	for id := range ids {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}
