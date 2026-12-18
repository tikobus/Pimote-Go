package session

import (
	"encoding/json"
	"errors"
	"math"
	"sort"

	"pimote/internal/jsonutil"
	"pimote/internal/mapping"
	"pimote/internal/protocol"
)

// Custom entry types Pimote treats specially in transcript projection.
const (
	ChatPost        = "pimote:chat-post"
	ChatPostHandled = "pimote:chat-post-handled"
	ChatPostRewound = "pimote:chat-post-rewound"
	ChatShared      = "pimote:shared-chat"
)

// ChatPostEntry is the persisted Pimote multi-user chat post custom entry payload.
type ChatPostEntry struct {
	EntryID      string
	SubmissionID string
	Username     string
	Shared       *bool
	Message      string
	Delivery     string
	Timestamp    float64
	Images       []map[string]any
}

// readChatPost parses a persisted chat post custom entry.
func readChatPost(entry Entry) *ChatPostEntry {
	if jsonutil.Str(entry, "customType") != ChatPost {
		return nil
	}
	data, ok := jsonutil.Map(entry["data"])
	if !ok {
		return nil
	}
	message, msgOK := jsonutil.String(data, "message")
	delivery, _ := jsonutil.String(data, "delivery")
	if !msgOK || (delivery != "steer" && delivery != "followUp" && delivery != "nextTurn") {
		return nil
	}
	timestamp, ok := jsonutil.Number(data["timestamp"])
	if !ok || math.IsNaN(timestamp) || math.IsInf(timestamp, 0) {
		return nil
	}
	submission, ok := jsonutil.Map(data["submission"])
	if !ok {
		return nil
	}
	id, idOK := jsonutil.String(submission, "id")
	username, userOK := jsonutil.String(submission, "username")
	if !idOK || !userOK {
		return nil
	}
	post := &ChatPostEntry{EntryID: jsonutil.Str(entry, "id"), SubmissionID: id, Username: username, Message: message, Delivery: delivery, Timestamp: timestamp}
	if rawImages, ok := data["images"].([]any); ok {
		images := make([]map[string]any, 0, len(rawImages))
		valid := true
		for _, raw := range rawImages {
			img, ok := jsonutil.Map(raw)
			if !ok || jsonutil.Str(img, "type") != "image" {
				valid = false
				break
			}
			mimeType, mimeOK := jsonutil.String(img, "mimeType")
			imageData, dataOK := jsonutil.String(img, "data")
			if !mimeOK || !dataOK {
				valid = false
				break
			}
			images = append(images, map[string]any{"type": "image", "mimeType": mimeType, "data": imageData})
		}
		if valid {
			post.Images = images
		}
	}
	if shared, ok := data["shared"].(bool); ok {
		post.Shared = &shared
	}
	return post
}

func userMessageForPost(post *ChatPostEntry) map[string]any {
	var content any = post.Message
	if len(post.Images) > 0 {
		blocks := make([]any, 0, len(post.Images)+1)
		blocks = append(blocks, map[string]any{"type": "text", "text": post.Message})
		for _, img := range post.Images {
			blocks = append(blocks, img)
		}
		content = blocks
	}
	return map[string]any{
		"role":      "user",
		"content":   content,
		"timestamp": post.Timestamp,
		"submission": map[string]any{
			"id":       post.SubmissionID,
			"username": post.Username,
		},
	}
}

func rewoundPostIDs(branch []Entry) map[string]bool {
	ids := map[string]bool{}
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") == "custom" && jsonutil.Str(entry, "customType") == ChatPostRewound {
			if data, ok := jsonutil.String(entry, "data"); ok {
				ids[data] = true
			}
		}
	}
	return ids
}

// VisibleFunc decides whether a persisted custom entry is rendered.
type VisibleFunc func(customType string) bool

// HiddenCustomEntries hides extension state markers by default (no renderer
// registry is exposed over RPC).
func HiddenCustomEntries(string) bool { return false }

type historyItem struct {
	position int
	entry    Entry
	ref      protocol.TranscriptEntry
	role     string
}

type historyRow struct {
	head  *historyItem
	items []*historyItem
}

type branchGroup struct {
	rows  []*historyRow
	items []*historyItem
}

// History builds windowed transcript projections over a session index.
type History struct {
	Index   *Index
	Visible VisibleFunc
	Mapper  *mapping.Mapper
}

// NewHistory creates a transcript history projection.
func NewHistory(idx *Index, visible VisibleFunc, mapper *mapping.Mapper) *History {
	if visible == nil {
		visible = HiddenCustomEntries
	}
	return &History{Index: idx, Visible: visible, Mapper: mapper}
}

func (h *History) visibleRole(entry Entry, basePromptID string) string {
	typ := jsonutil.Str(entry, "type")
	switch typ {
	case "message":
		id := jsonutil.Str(entry, "id")
		msg, _ := jsonutil.Map(entry["message"])
		role := jsonutil.Str(msg, "role")
		if id == basePromptID {
			return ""
		}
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
		ct := jsonutil.Str(entry, "customType")
		if ct == ChatPostHandled || ct == ChatPostRewound || ct == ChatShared {
			return ""
		}
		if h.Visible(ct) {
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
	}
	return ""
}

func (h *History) groupBranch(branch []Entry) *branchGroup {
	basePromptID := ""
	for _, e := range branch {
		if jsonutil.Str(e, "type") == "message" {
			msg, _ := jsonutil.Map(e["message"])
			if jsonutil.Str(msg, "role") == "system" {
				basePromptID = jsonutil.Str(e, "id")
				break
			}
		}
	}
	analysis := analyzeChatBranch(branch)
	rewound := analysis.Rewound
	posts := map[string]*historyItem{}
	pendingCalls := map[string]*historyRow{}
	g := &branchGroup{}
	for _, branchEntry := range branch {
		entry := branchEntry
		id := jsonutil.Str(entry, "id")
		parentID, hasParent := jsonutil.String(entry, "parentId")
		ref := protocol.TranscriptEntry{
			ID:      id,
			Type:    jsonutil.Str(entry, "type"),
			Visible: false,
		}
		if hasParent && parentID != "" {
			p := parentID
			ref.ParentID = &p
		}
		typ := jsonutil.Str(entry, "type")
		var msg map[string]any
		role := ""
		if typ == "message" {
			msg, _ = jsonutil.Map(entry["message"])
			role = jsonutil.Str(msg, "role")
			if role == "user" {
				sub, hasSub := jsonutil.Map(entry["submission"])
				if !hasSub || jsonutil.Str(sub, "id") == "" {
					if trimmed, ok := analysis.TrimmedNative[id]; ok {
						entry = trimmed
						msg, _ = jsonutil.Map(entry["message"])
					}
				}
			}
		}
		item := &historyItem{position: len(g.items), entry: entry, ref: ref}
		g.items = append(g.items, item)
		if typ == "message" && role == "assistant" {
			pendingCalls = map[string]*historyRow{}
		}
		if typ == "message" && (role == "assistant" || role == "user" || role == "toolResult" || role == "system" || role == "custom") &&
			(!jsonutil.Has(msg, "content") || msg["content"] == nil || (role == "assistant" && !isArray(msg["content"]))) {
			if len(g.rows) > 0 {
				last := g.rows[len(g.rows)-1]
				last.items = append(last.items, item)
			}
			continue
		}
		customType := jsonutil.Str(entry, "customType")
		if typ == "custom" && customType == ChatPost {
			if post := readChatPost(entry); post != nil && !rewound[post.SubmissionID] {
				posts[post.SubmissionID] = item
				item.role = "user"
				if action := analysis.ActionByPost[id]; action != "" {
					ref.ActionEntryID = action
				}
			}
		} else if typ == "message" && role == "toolResult" {
			callID := jsonutil.Str(msg, "toolCallId")
			if owner, ok := pendingCalls[callID]; ok {
				delete(pendingCalls, callID)
				ref.OwnerEntryID = owner.head.ref.ID
				item.role = "toolResult"
				item.ref = ref
				owner.items = append(owner.items, item)
				continue
			}
		} else if typ == "message" && role == "user" {
			if sub, ok := jsonutil.Map(entry["submission"]); ok && jsonutil.Str(sub, "id") != "" {
				if post, ok := posts[jsonutil.Str(sub, "id")]; ok {
					post.ref.ActionEntryID = id
					ref.OwnerEntryID = post.ref.ID
				} else {
					item.role = "user"
				}
			} else if analysis.SuppressedNative[id] {
				item.role = ""
			} else {
				item.role = "user"
			}
		} else {
			item.role = h.visibleRole(entry, basePromptID)
		}
		item.ref = ref
		if item.role == "" {
			if len(g.rows) > 0 {
				last := g.rows[len(g.rows)-1]
				last.items = append(last.items, item)
			}
			continue
		}
		ref.Visible = true
		item.ref = ref
		var items []*historyItem
		if len(g.rows) == 0 {
			items = append([]*historyItem{}, g.items...)
		} else {
			items = []*historyItem{item}
		}
		row := &historyRow{head: item, items: items}
		g.rows = append(g.rows, row)
		if typ == "message" {
			if jsonutil.Str(msg, "role") == "assistant" {
				blocks, _ := jsonutil.Slice(msg["content"])
				for _, raw := range blocks {
					block, ok := jsonutil.Map(raw)
					if !ok || jsonutil.Str(block, "type") != "toolCall" {
						continue
					}
					callID := jsonutil.Str(block, "id")
					if callID != "" {
						pendingCalls[callID] = row
					}
				}
			}
		}
	}
	return g
}

func isArray(v any) bool {
	_, ok := v.([]any)
	return ok
}

func (h *History) messageFor(item *historyItem) (protocol.AgentMessage, error) {
	entry := item.entry
	typ := jsonutil.Str(entry, "type")
	if typ == "custom" {
		if post := readChatPost(entry); post != nil {
			mapped := h.Mapper.MapAgentMessage(userMessageForPost(post))
			mapped.EntryID = jsonutil.Str(entry, "id")
			mapped.SubmissionID = post.SubmissionID
			mapped.Username = post.Username
			return mapped, nil
		}
		mapped := h.Mapper.MapCustomEntry(entry)
		return mapped, nil
	}
	msgs := mapping.EntryToContextMessages(entry)
	var chosen map[string]any
	for _, msg := range msgs {
		if jsonutil.Str(msg, "role") == item.role {
			chosen = msg
			break
		}
	}
	if chosen == nil && len(msgs) > 0 {
		chosen = msgs[0]
	}
	if chosen == nil {
		return protocol.AgentMessage{}, errors.New("No transcript message for " + jsonutil.Str(entry, "id"))
	}
	mapped := h.Mapper.MapAgentMessage(chosen)
	mapped.EntryID = jsonutil.Str(entry, "id")
	if typ == "message" && item.role == "user" {
		if sub, ok := jsonutil.Map(entry["submission"]); ok {
			mapped.SubmissionID = jsonutil.Str(sub, "id")
			mapped.Username = jsonutil.Str(sub, "username")
		}
	}
	return mapped, nil
}

func (h *History) projectRow(row *historyRow, include func(string) bool) {
	for _, item := range row.items {
		if item.role == "" || !include(item.ref.ID) {
			continue
		}
		msg, err := h.messageFor(item)
		if err != nil {
			continue
		}
		m := msg
		item.ref.Message = &m
	}
}

func (h *History) path(leafID *string) (*branchGroup, error) {
	leaf := ""
	if leafID != nil {
		leaf = *leafID
		if leafID != nil && *leafID != "" {
			if _, ok := h.Index.ByID[*leafID]; !ok {
				return nil, errors.New("Unknown transcript leaf")
			}
		}
	} else {
		leaf = h.Index.LeafID
	}
	if leaf == "" {
		return h.groupBranch(nil), nil
	}
	return h.groupBranch(h.Index.BranchPath(leaf)), nil
}

type locateResult struct {
	index    int
	anchorID string
}

func locate(g *branchGroup, anchor protocol.TranscriptAnchor) (locateResult, error) {
	if anchor.Kind == "tail" {
		return locateResult{index: len(g.rows) - 1}, nil
	}
	var target *historyItem
	for _, item := range g.items {
		if item.ref.ID == anchor.EntryID {
			target = item
			break
		}
	}
	if anchor.EntryID != "" && target == nil {
		return locateResult{}, errors.New("Transcript anchor is not on the requested branch")
	}
	owner := ""
	if target != nil {
		owner = target.ref.OwnerEntryID
		if owner == "" {
			owner = target.ref.ID
		}
	}
	position := -1
	if target == nil {
		position = len(g.rows)
	} else {
		for i, row := range g.rows {
			if row.head.ref.ID == owner {
				position = i
				break
			}
		}
		if position == -1 {
			// State-only anchor between rows.
			position = 0
			for _, item := range g.items {
				if item == target {
					break
				}
				if item.ref.Visible {
					position++
				}
			}
			if anchor.Kind == "after" {
				return locateResult{index: position}, nil
			}
			if anchor.Kind == "around" && position > len(g.rows)-1 {
				position = len(g.rows) - 1
			}
		}
		if position < 0 {
			position = 0
		}
	}
	switch anchor.Kind {
	case "before":
		return locateResult{index: position - 1}, nil
	case "after":
		return locateResult{index: position + 1}, nil
	case "previous":
		position--
		for position >= 0 && g.rows[position].head.role != anchor.Role {
			position--
		}
	}
	res := locateResult{index: position}
	if position >= 0 && position < len(g.rows) {
		res.anchorID = g.rows[position].head.ref.ID
	}
	return res, nil
}

func marshalSize(v any) int {
	b, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(b)
}

// Window returns one page of transcript entries around the query anchor.
func (h *History) Window(query protocol.TranscriptQuery) (protocol.TranscriptWindow, error) {
	var leafPtr *string
	if query.LeafID != "" {
		l := query.LeafID
		leafPtr = &l
	}
	g, err := h.path(leafPtr)
	if err != nil {
		return protocol.TranscriptWindow{}, err
	}
	if len(g.rows) == 0 {
		return protocol.TranscriptWindow{Entries: []protocol.TranscriptEntry{}, HasOlder: false, HasNewer: false}, nil
	}
	loc, err := locate(g, query.Anchor)
	if err != nil {
		return protocol.TranscriptWindow{}, err
	}
	known := map[string]bool{}
	for _, id := range query.KnownEntryIDs {
		known[id] = true
	}
	maxBytes := query.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 256 * 1024
	}
	count := query.Count
	if count < 0 {
		count = 0
	}
	first := len(g.items)
	last := -1
	start := loc.index
	end := loc.index
	bytes := 0
	for i := 0; i < count; i++ {
		forward := query.Anchor.Kind == "after" || (query.Anchor.Kind == "around" && (start <= 0 || (end < len(g.rows)-1 && i%2 == 0)))
		next := loc.index
		if i > 0 {
			if forward {
				next = end + 1
			} else {
				next = start - 1
			}
		}
		if next < 0 || next >= len(g.rows) {
			break
		}
		row := g.rows[next]
		rowStart := row.items[0].position
		rowEnd := row.items[len(row.items)-1].position
		left := rowStart
		if i > 0 && first < left {
			left = first
		}
		right := rowEnd
		if i > 0 && last > right {
			right = last
		}
		if i == 0 {
			left = rowStart
		}
		for p := left; p < first && p <= right; p++ {
			bytes += marshalSize(g.items[p].ref) + 1
		}
		if i > 0 {
			for p := last + 1; p <= right; p++ {
				bytes += marshalSize(g.items[p].ref) + 1
			}
		}
		h.projectRow(row, func(id string) bool { return !known[id] })
		for _, item := range row.items {
			if item.ref.Message != nil {
				bytes += marshalSize(item.ref.Message) + 11
			}
		}
		if i > 0 && bytes > maxBytes {
			for _, item := range row.items {
				item.ref.Message = nil
			}
			break
		}
		if next < start {
			start = next
		}
		if next > end {
			end = next
		}
		first = left
		last = right
	}
	if last < 0 {
		return protocol.TranscriptWindow{
			Entries:  []protocol.TranscriptEntry{},
			HasOlder: false,
			HasNewer: false,
			AnchorID: loc.anchorID,
		}, nil
	}
	src := g.items[first : last+1]
	entries := make([]protocol.TranscriptEntry, 0, len(src))
	for _, item := range src {
		entries = append(entries, item.ref)
	}
	win := protocol.TranscriptWindow{
		Entries:  entries,
		HasOlder: start > 0,
		HasNewer: end < len(g.rows)-1,
		AnchorID: loc.anchorID,
	}
	if start >= 0 && start < len(g.rows) {
		win.FirstID = g.rows[start].head.ref.ID
	}
	if end >= 0 && end < len(g.rows) {
		win.LastID = g.rows[end].head.ref.ID
	}
	return win, nil
}

// Content returns full projected entries for the requested ids.
func (h *History) Content(entryIDs []string, leafID *string) (protocol.TranscriptWindow, error) {
	g, err := h.path(leafID)
	if err != nil {
		return protocol.TranscriptWindow{}, err
	}
	idSet := map[string]bool{}
	for _, id := range entryIDs {
		idSet[id] = true
	}
	entries := make([]protocol.TranscriptEntry, 0, len(idSet))
	found := map[string]bool{}
	for _, item := range g.items {
		if idSet[item.ref.ID] {
			entries = append(entries, item.ref)
			found[item.ref.ID] = true
		}
	}
	if len(entries) != len(idSet) {
		if leafID != nil && *leafID != "" {
			return protocol.TranscriptWindow{}, errors.New("Transcript entry is not on the requested branch")
		}
		for id := range idSet {
			if found[id] {
				continue
			}
			item := h.itemByID(id)
			if item == nil {
				return protocol.TranscriptWindow{}, errors.New("Unknown transcript entry")
			}
			if item.role != "" {
				msg, err := h.messageFor(item)
				if err == nil {
					m := msg
					item.ref.Message = &m
				}
			}
			entries = append(entries, item.ref)
		}
	}
	for _, row := range g.rows {
		hit := false
		for _, item := range row.items {
			if idSet[item.ref.ID] {
				hit = true
				break
			}
		}
		if hit {
			h.projectRow(row, func(id string) bool { return idSet[id] })
		}
	}
	return protocol.TranscriptWindow{Entries: entries, HasOlder: false, HasNewer: false}, nil
}

// ActionTarget maps a chat post entry to its action entry when applicable.
func (h *History) ActionTarget(entryID string) string {
	entry, ok := h.Index.ByID[entryID]
	if !ok || jsonutil.Str(entry, "type") != "custom" || jsonutil.Str(entry, "customType") != ChatPost {
		return entryID
	}
	g, err := h.path(nil)
	if err != nil {
		return entryID
	}
	for _, item := range g.items {
		if item.ref.ID == entryID {
			if item.ref.ActionEntryID != "" {
				return item.ref.ActionEntryID
			}
			return entryID
		}
	}
	return entryID
}

func (h *History) itemByID(entryID string) *historyItem {
	entry, ok := h.Index.ByID[entryID]
	if !ok {
		return nil
	}
	context := []Entry{entry}
	if jsonutil.Str(entry, "type") == "message" {
		msg, _ := jsonutil.Map(entry["message"])
		role := jsonutil.Str(msg, "role")
		submission, hasSubmission := jsonutil.Map(entry["submission"])
		needsOwner := role == "toolResult" || role == "system" || (role == "user" && hasSubmission)
		parentID := jsonutil.Str(entry, "parentId")
		seen := map[string]bool{}
		for needsOwner && parentID != "" && !seen[parentID] {
			seen[parentID] = true
			parent, ok := h.Index.ByID[parentID]
			if !ok {
				break
			}
			if role == "toolResult" && jsonutil.Str(parent, "type") == "message" {
				pm, _ := jsonutil.Map(parent["message"])
				if jsonutil.Str(pm, "role") == "assistant" {
					context = append([]Entry{parent}, context...)
					break
				}
			}
			if role == "user" && jsonutil.Str(parent, "type") == "custom" {
				if post := readChatPost(parent); post != nil && post.SubmissionID == jsonutil.Str(submission, "id") {
					context = append([]Entry{parent}, context...)
					break
				}
			}
			if role == "system" && jsonutil.Str(parent, "type") == "message" {
				pm, _ := jsonutil.Map(parent["message"])
				if jsonutil.Str(pm, "role") == "system" {
					context = append([]Entry{parent}, context...)
					break
				}
			}
			parentID = jsonutil.Str(parent, "parentId")
		}
	}
	g := h.groupBranch(context)
	if len(g.items) == 0 {
		return nil
	}
	return g.items[len(g.items)-1]
}

// Reference returns the structural ref for one entry without a message body.
func (h *History) Reference(entryID string) *protocol.TranscriptEntry {
	item := h.itemByID(entryID)
	if item == nil {
		return nil
	}
	ref := item.ref
	return &ref
}

// SortedKnownIDs is a helper for deterministic tests.
func SortedKnownIDs(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}
