package session

import (
	"strings"

	"pimote/internal/jsonutil"
)

// ChatPromptSeparator joins batched chat posts (and direct prompt context
// posts) into one vanilla pi prompt message.
const ChatPromptSeparator = "\n\n"

type chatPostRecord struct {
	Entry Entry
	ID    string
	Post  *ChatPostEntry
}

// chatBranchAnalysis links persisted chat posts to the native pi user messages
// that delivered them. On patched pi the native message carries submission, so
// linking is exact. Vanilla pi strips submission, so we fall back to matching
// the native message text against pending post messages.
type chatBranchAnalysis struct {
	Posts            []*chatPostRecord
	BySub            map[string]*chatPostRecord
	ByEntryID        map[string]*chatPostRecord
	Received         map[string]bool
	Handled          map[string]bool
	Rewound          map[string]bool
	ActionByPost     map[string]string
	ExactAction      map[string]string
	SuppressedNative map[string]bool
	TrimmedNative    map[string]Entry
}

func analyzeChatBranch(branch []Entry) *chatBranchAnalysis {
	a := &chatBranchAnalysis{
		BySub:            map[string]*chatPostRecord{},
		ByEntryID:        map[string]*chatPostRecord{},
		Received:         map[string]bool{},
		Handled:          map[string]bool{},
		Rewound:          map[string]bool{},
		ActionByPost:     map[string]string{},
		ExactAction:      map[string]string{},
		SuppressedNative: map[string]bool{},
		TrimmedNative:    map[string]Entry{},
	}
	// Rewound markers can be appended at the end of the branch, so collect them
	// before deciding which posts are active.
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") == "custom" && jsonutil.Str(entry, "customType") == ChatPostRewound {
			if data, ok := jsonutil.String(entry, "data"); ok {
				a.Rewound[data] = true
			}
		}
	}
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") != "custom" {
			continue
		}
		ct := jsonutil.Str(entry, "customType")
		if ct == ChatPostHandled {
			if data, ok := jsonutil.String(entry, "data"); ok {
				a.Handled[data] = true
			}
			continue
		}
		if ct != ChatPost {
			continue
		}
		post := readChatPost(entry)
		if post == nil || a.Rewound[post.SubmissionID] {
			continue
		}
		rec := &chatPostRecord{Entry: entry, ID: jsonutil.Str(entry, "id"), Post: post}
		a.Posts = append(a.Posts, rec)
		a.ByEntryID[rec.ID] = rec
		if _, exists := a.BySub[post.SubmissionID]; !exists {
			a.BySub[post.SubmissionID] = rec
		}
	}
	// Exact submission links (patched pi).
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") != "message" {
			continue
		}
		msg, _ := jsonutil.Map(entry["message"])
		if jsonutil.Str(msg, "role") != "user" {
			continue
		}
		sub, ok := jsonutil.Map(entry["submission"])
		if !ok {
			continue
		}
		subID := jsonutil.Str(sub, "id")
		if subID == "" {
			continue
		}
		if rec, ok := a.BySub[subID]; ok {
			a.Received[subID] = true
			a.ActionByPost[rec.ID] = jsonutil.Str(entry, "id")
			a.ExactAction[rec.ID] = jsonutil.Str(entry, "id")
		}
	}
	// Vanilla pi fallback: posts are saved as custom entries before the
	// combined native user message is persisted.
	pending := make([]*chatPostRecord, 0)
	for _, entry := range branch {
		typ := jsonutil.Str(entry, "type")
		if typ == "custom" {
			ct := jsonutil.Str(entry, "customType")
			switch ct {
			case ChatPost:
				rec := a.ByEntryID[jsonutil.Str(entry, "id")]
				if rec == nil {
					continue
				}
				sub := rec.Post.SubmissionID
				if a.Rewound[sub] || a.Handled[sub] || a.Received[sub] {
					continue
				}
				pending = append(pending, rec)
			case ChatPostHandled:
				if data, ok := jsonutil.String(entry, "data"); ok {
					pending = removePendingPost(pending, data)
				}
			case ChatPostRewound:
				if data, ok := jsonutil.String(entry, "data"); ok {
					pending = removePendingPost(pending, data)
				}
			}
			continue
		}
		if typ != "message" || len(pending) == 0 {
			continue
		}
		msg, ok := jsonutil.Map(entry["message"])
		if !ok || jsonutil.Str(msg, "role") != "user" {
			continue
		}
		if sub, ok := jsonutil.Map(entry["submission"]); ok && jsonutil.Str(sub, "id") != "" {
			// Already linked exactly; do not fall back to text matching.
			if data, ok := jsonutil.String(sub, "id"); ok {
				pending = removePendingPost(pending, data)
			}
			continue
		}
		text := ContentText(msg["content"])
		if text == "" {
			continue
		}
		matched := 0
		directPrefix := ""
		batch := false
		for k := len(pending); k >= 1; k-- {
			msgs := make([]string, k)
			for i := 0; i < k; i++ {
				msgs[i] = pending[len(pending)-k+i].Post.Message
			}
			joined := strings.Join(msgs, ChatPromptSeparator)
			if text == joined {
				matched = k
				batch = true
				break
			}
			if strings.HasSuffix(text, ChatPromptSeparator+joined) {
				matched = k
				directPrefix = text[:len(text)-len(ChatPromptSeparator)-len(joined)]
				break
			}
		}
		if matched == 0 {
			continue
		}
		nativeID := jsonutil.Str(entry, "id")
		matchedRecords := pending[len(pending)-matched:]
		imageCount := 0
		for _, rec := range matchedRecords {
			a.Received[rec.Post.SubmissionID] = true
			a.ActionByPost[rec.ID] = nativeID
			imageCount += len(rec.Post.Images)
		}
		pending = pending[:len(pending)-matched]
		if batch || directPrefix == "" {
			a.SuppressedNative[nativeID] = true
		} else {
			a.TrimmedNative[nativeID] = trimNativeUserEntry(entry, directPrefix, imageCount)
		}
	}
	return a
}

func removePendingPost(pending []*chatPostRecord, submissionID string) []*chatPostRecord {
	if submissionID == "" {
		return pending
	}
	for i, rec := range pending {
		if rec.Post.SubmissionID == submissionID {
			return append(pending[:i], pending[i+1:]...)
		}
	}
	return pending
}

// trimNativeUserEntry clones a native user entry whose message combined a
// direct prompt with chat context posts, keeping only the direct prompt part.
func trimNativeUserEntry(entry Entry, prefix string, matchedPostImages int) Entry {
	cloned := make(Entry, len(entry))
	for k, v := range entry {
		cloned[k] = v
	}
	msg, _ := jsonutil.Map(entry["message"])
	msgClone := make(map[string]any, len(msg))
	for k, v := range msg {
		msgClone[k] = v
	}
	content := msg["content"]
	if _, isString := content.(string); isString {
		msgClone["content"] = prefix
	} else if blocks, ok := jsonutil.Slice(content); ok {
		totalImages := 0
		for _, raw := range blocks {
			block, ok := jsonutil.Map(raw)
			if ok && jsonutil.Str(block, "type") == "image" {
				totalImages++
			}
		}
		keepImages := totalImages - matchedPostImages
		if keepImages < 0 {
			keepImages = 0
		}
		newBlocks := make([]any, 0, 1+keepImages)
		wroteText := false
		for _, raw := range blocks {
			block, ok := jsonutil.Map(raw)
			if !ok {
				continue
			}
			switch jsonutil.Str(block, "type") {
			case "text":
				if !wroteText {
					newBlocks = append(newBlocks, map[string]any{"type": "text", "text": prefix})
					wroteText = true
				}
			case "image":
				if keepImages > 0 {
					newBlocks = append(newBlocks, block)
					keepImages--
				}
			}
		}
		if !wroteText {
			newBlocks = append([]any{map[string]any{"type": "text", "text": prefix}}, newBlocks...)
		}
		msgClone["content"] = newBlocks
	} else {
		msgClone["content"] = prefix
	}
	cloned["message"] = msgClone
	delete(cloned, "submission")
	return cloned
}

// stagedChatPosts returns the posts persisted on the branch that have not been
// delivered to pi or marked handled.
func stagedChatPosts(branch []Entry) []*ChatPostEntry {
	a := analyzeChatBranch(branch)
	out := make([]*ChatPostEntry, 0)
	for _, rec := range a.Posts {
		sub := rec.Post.SubmissionID
		if a.Received[sub] || a.Handled[sub] {
			continue
		}
		out = append(out, rec.Post)
	}
	return out
}

func displayChatEntry(source Entry, post *ChatPostEntry, id string) Entry {
	if id == "" {
		id = jsonutil.Str(source, "id")
	}
	entry := Entry{
		"type":       "message",
		"id":         id,
		"timestamp":  source["timestamp"],
		"message":    userMessageForPost(post),
		"submission": map[string]any{"id": post.SubmissionID, "username": post.Username},
	}
	if parent, ok := source["parentId"]; ok {
		entry["parentId"] = parent
	}
	return entry
}

// ProjectChatEntries mirrors Pimote's projectChatEntries: persisted chat posts
// render at their post position as user messages, submission-attributed native
// messages are suppressed, and vanilla combined messages are trimmed/matched.
func ProjectChatEntries(entries []Entry, branch []Entry) []Entry {
	a := analyzeChatBranch(branch)
	if len(a.Posts) == 0 && len(a.Rewound) == 0 {
		return entries
	}
	visible := make(map[string]bool, len(entries))
	for _, entry := range entries {
		visible[jsonutil.Str(entry, "id")] = true
	}
	projected := make([]Entry, 0, len(entries))
	for _, entry := range entries {
		id := jsonutil.Str(entry, "id")
		typ := jsonutil.Str(entry, "type")
		if typ == "custom" && jsonutil.Str(entry, "customType") == ChatPost {
			post := readChatPost(entry)
			if post == nil || a.Rewound[post.SubmissionID] {
				continue
			}
			displayID := id
			if actionID, ok := a.ExactAction[id]; ok && actionID != "" && visible[actionID] {
				displayID = actionID
			}
			projected = append(projected, displayChatEntry(entry, post, displayID))
			continue
		}
		if typ == "message" {
			msg, _ := jsonutil.Map(entry["message"])
			if jsonutil.Str(msg, "role") == "user" {
				if sub, ok := jsonutil.Map(entry["submission"]); ok {
					if subID := jsonutil.Str(sub, "id"); subID != "" {
						if rec, ok := a.BySub[subID]; ok {
							if visible[rec.ID] {
								continue
							}
							projected = append(projected, displayChatEntry(entry, rec.Post, id))
							continue
						}
					}
				}
				if a.SuppressedNative[id] {
					continue
				}
				if trimmed, ok := a.TrimmedNative[id]; ok {
					projected = append(projected, trimmed)
					continue
				}
			}
		}
		projected = append(projected, entry)
	}
	if len(projected) > 0 && jsonutil.Str(projected[0], "type") == "compaction" {
		waiting := make([]Entry, 0)
		for _, rec := range a.Posts {
			sub := rec.Post.SubmissionID
			if visible[rec.ID] || a.Received[sub] || a.Handled[sub] {
				continue
			}
			waiting = append(waiting, displayChatEntry(rec.Entry, rec.Post, rec.ID))
		}
		if len(waiting) > 0 {
			next := make([]Entry, 0, len(projected)+len(waiting))
			next = append(next, projected[0])
			next = append(next, waiting...)
			next = append(next, projected[1:]...)
			projected = next
		}
	}
	return projected
}
