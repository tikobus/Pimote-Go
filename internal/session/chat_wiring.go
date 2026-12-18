package session

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"time"
	"unicode"

	"pimote/internal/jsonutil"
	"pimote/internal/pi"
	"pimote/internal/protocol"
)

// Chat returns the session's multi-user chat runtime when available.
func (s *Slot) Chat() *SessionChat {
	if s == nil {
		return nil
	}
	return s.chat
}

// BridgeAppendEntry appends a custom entry through the pi extension bridge and
// returns its persisted entry id.
func (s *Slot) BridgeAppendEntry(ctx context.Context, customType string, data any) (string, error) {
	res, err := s.bridgeCall(ctx, map[string]any{
		"op":         "append_entry",
		"customType": customType,
		"data":       data,
	})
	if err != nil {
		return "", err
	}
	id, _ := res["entryId"].(string)
	return id, nil
}

func (s *Slot) initChat() {
	if s.chat != nil {
		return
	}
	s.chat = NewSessionChat(ChatOptions{
		ConnectedUsers: s.connectedChatUsers,
		Busy: func() bool {
			st := s.State()
			return st.IsStreaming || st.IsCompacting || st.IsNavigatingTree
		},
		Streaming: func() bool { return s.State().IsStreaming },
		Admit: func(action func() error) error {
			return s.RunPromptAdmission(0, action)
		},
		ReadBranch: func() []Entry {
			idx, err := s.LoadIndex()
			if err != nil || idx == nil {
				return nil
			}
			return idx.BranchPath("")
		},
		SavePost: func(post *ChatPostEntry) (string, error) {
			return s.BridgeAppendEntry(context.Background(), ChatPost, chatPostData(post))
		},
		MarkHandled: func(submissionID string) error {
			_, err := s.BridgeAppendEntry(context.Background(), ChatPostHandled, submissionID)
			return err
		},
		Start: s.startChat,
		Queue: s.queueChatPost,
		NativeQueueIDs: func() []string {
			steer, follow := s.Queue()
			return s.chat.NativeQueueIDsFor(steer, follow)
		},
		Recall:           s.recallQueuedChatMessage,
		RotationDispatch: func(users []string, archiveAfterReply bool) {},
		DoneRevision:     func() string { return "" },
		RotationPending:  func(pending bool) {},
		PublishChat: func(snapshot protocol.SessionChatSnapshot) {
			s.eventBuffer.PublishSessionChat(s.SessionID(), snapshot, s.sendSessionEvent)
		},
		PublishMessage: func(message protocol.AgentMessage, clientMessageID string) {
			s.eventBuffer.PublishChatMessage(s.SessionID(), message, clientMessageID, s.sendSessionEvent)
		},
		ResolveImages: func(refs []string, maxBase64 int) ([]map[string]any, error) {
			if s.manager == nil || s.manager.img == nil {
				return nil, errors.New("Images are unavailable")
			}
			resolved, err := s.manager.img.ResolveInputs(refs, maxBase64)
			if err != nil {
				return nil, err
			}
			out := make([]map[string]any, 0, len(resolved))
			for _, img := range resolved {
				out = append(out, map[string]any{
					"type":     img.Type,
					"data":     img.Data,
					"mimeType": img.MimeType,
				})
			}
			return out, nil
		},
		MapMessage: func(raw map[string]any) protocol.AgentMessage {
			return s.manager.Mapper.MapAgentMessage(raw)
		},
		RecordSubmission: func(submissionID string, shared bool) {
			if s.chatPresence != nil {
				s.chatPresence.RecordSubmission(submissionID, shared)
			}
		},
	})
}

func (s *Slot) initChatPresence() {
	if s.chat == nil {
		return
	}
	var entries []Entry
	if idx, err := s.LoadIndex(); err == nil && idx != nil {
		entries = idx.BranchPath("")
	}
	s.chatPresence = NewChatPresence(entries, func(shared bool) error {
		_, err := s.BridgeAppendEntry(context.Background(), ChatShared, map[string]any{"shared": shared})
		return err
	}, nil)
	s.RefreshChatPresence()
}

func (s *Slot) connectedChatUsers() []string {
	observers := s.Observers()
	seen := map[string]bool{}
	users := make([]string, 0, len(observers))
	for _, obs := range observers {
		if obs == nil || !obs.Attached || obs.Username == "" || seen[obs.Username] {
			continue
		}
		seen[obs.Username] = true
		users = append(users, obs.Username)
	}
	sort.Strings(users)
	return users
}

// RefreshChatPresence republishes chat participants and the chat snapshot.
func (s *Slot) RefreshChatPresence() {
	if s == nil || s.chat == nil {
		return
	}
	snapshot := s.chat.Snapshot()
	if s.chatPresence != nil {
		s.chatPresence.Refresh(snapshot.Participants)
	}
	s.chat.PublishSnapshot()
}

func chatPostData(post *ChatPostEntry) map[string]any {
	data := map[string]any{
		"message":   post.Message,
		"delivery":  post.Delivery,
		"timestamp": post.Timestamp,
		"submission": map[string]any{
			"id":       post.SubmissionID,
			"username": post.Username,
		},
	}
	if post.Shared != nil {
		data["shared"] = *post.Shared
	}
	if len(post.Images) > 0 {
		images := make([]any, 0, len(post.Images))
		for _, img := range post.Images {
			images = append(images, img)
		}
		data["images"] = images
	}
	return data
}

func chatPostImages(images []map[string]any) []pi.Image {
	if len(images) == 0 {
		return nil
	}
	out := make([]pi.Image, 0, len(images))
	for _, img := range images {
		out = append(out, pi.Image{
			Type:     jsonutil.Str(img, "type"),
			Data:     jsonutil.Str(img, "data"),
			MimeType: jsonutil.Str(img, "mimeType"),
		})
	}
	return out
}

func trimStartSpace(s string) string {
	return strings.TrimLeftFunc(s, unicode.IsSpace)
}

// startChat starts a chat kickoff batch as one vanilla pi prompt.
func (s *Slot) startChat(starter *ChatPostEntry, contextPosts []*ChatPostEntry, onStarted func()) (string, error) {
	if starter == nil {
		return "handled", nil
	}
	client := s.Client()
	if client == nil {
		return "", errors.New("session is not running")
	}
	text := starter.Message
	if trimmed := trimStartSpace(text); strings.HasPrefix(trimmed, "/") {
		text = trimmed
	}
	messages := make([]string, 0, len(contextPosts)+1)
	messages = append(messages, text)
	images := chatPostImages(starter.Images)
	for _, post := range contextPosts {
		if post == nil {
			continue
		}
		messages = append(messages, post.Message)
		images = append(images, chatPostImages(post.Images)...)
	}
	combined := strings.Join(messages, ChatPromptSeparator)
	if onStarted != nil {
		onStarted()
	}
	res, err := client.Prompt(context.Background(), combined, images, "")
	if err != nil {
		return "", err
	}
	outcome := res.Disposition
	if outcome == "" {
		outcome = "queued"
	}
	return outcome, nil
}

// queueChatPost sends one chat post to the native steering/follow-up queue.
func (s *Slot) queueChatPost(post *ChatPostEntry, delivery string) (string, error) {
	client := s.Client()
	if client == nil {
		return "", errors.New("session is not running")
	}
	images := chatPostImages(post.Images)
	var (
		res pi.PromptResult
		err error
	)
	if delivery == "steer" {
		res, err = client.Steer(context.Background(), post.Message, images)
	} else {
		res, err = client.FollowUp(context.Background(), post.Message, images)
	}
	if err != nil {
		return "", err
	}
	outcome := res.Disposition
	if outcome == "" {
		outcome = "queued"
	}
	return outcome, nil
}

// Schedule asks the chat runtime to re-evaluate its kickoff timer.
func (c *SessionChat) Schedule() {
	if c == nil {
		return
	}
	c.schedule()
}

// NativeQueueIDsFor maps native queue text entries back to chat submission ids.
func (c *SessionChat) NativeQueueIDsFor(steering, followUp []string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	used := map[string]bool{}
	ids := make([]string, 0)
	match := func(texts []string, kind string) {
		for _, text := range texts {
			var best *runningSubmission
			for _, sub := range c.running {
				if sub == nil || used[sub.pending.SubmissionID] {
					continue
				}
				if sub.pending.Message != text || string(sub.pending.Delivery) != kind {
					continue
				}
				if best == nil || sub.order < best.order {
					best = sub
				}
			}
			if best != nil {
				used[best.pending.SubmissionID] = true
				ids = append(ids, best.pending.SubmissionID)
			}
		}
	}
	match(steering, "steer")
	match(followUp, "followUp")
	return ids
}

// removeDeliveredQueueText mirrors pi's user message_start queue splice.
func (s *Slot) removeDeliveredQueueText(text string) {
	s.queueMu.Lock()
	removed := false
	for i, msg := range s.pendingSteer {
		if msg == text {
			s.pendingSteer = append(s.pendingSteer[:i], s.pendingSteer[i+1:]...)
			removed = true
			break
		}
	}
	if !removed {
		for i, msg := range s.pendingFollowU {
			if msg == text {
				s.pendingFollowU = append(s.pendingFollowU[:i], s.pendingFollowU[i+1:]...)
				break
			}
		}
	}
	s.queueMu.Unlock()
}

func (s *Slot) storeUserChatMatch(match *NativeChatMatch, text string) {
	s.userChatMu.Lock()
	s.userChatMatch = match
	s.userChatText = text
	s.userChatSet = true
	s.userChatMu.Unlock()
}

func (s *Slot) takeUserChatMatch() (*NativeChatMatch, string, bool) {
	s.userChatMu.Lock()
	defer s.userChatMu.Unlock()
	match, text, set := s.userChatMatch, s.userChatText, s.userChatSet
	s.userChatMatch = nil
	s.userChatText = ""
	s.userChatSet = false
	return match, text, set
}

func (s *Slot) prepareChatUserMessageStart(msg map[string]any) {
	if s.chat == nil || msg == nil || jsonutil.Str(msg, "role") != "user" {
		return
	}
	text := ContentText(msg["content"])
	s.removeDeliveredQueueText(text)
	match := s.chat.PeekNativeUser(text)
	s.storeUserChatMatch(match, text)
}

// ResolveMessageEntryID waits briefly for pi to persist a message and returns
// the matching entry id.
func (s *Slot) ResolveMessageEntryID(msg map[string]any) string {
	if msg == nil || s.SessionFile() == "" {
		return ""
	}
	deadline := time.Now().Add(150 * time.Millisecond)
	for {
		if idx, err := s.LoadIndex(); err == nil && idx != nil {
			branch := idx.BranchPath("")
			for i := len(branch) - 1; i >= 0; i-- {
				entry := branch[i]
				if jsonutil.Str(entry, "type") != "message" {
					continue
				}
				candidate, _ := jsonutil.Map(entry["message"])
				if candidate == nil {
					continue
				}
				if reflect.DeepEqual(candidate, msg) {
					return jsonutil.Str(entry, "id")
				}
			}
		}
		if !time.Now().Before(deadline) {
			return ""
		}
		time.Sleep(3 * time.Millisecond)
	}
}

func copyRecordWithMessage(record map[string]any, msg map[string]any, entryID string) map[string]any {
	cloned := make(map[string]any, len(record)+1)
	for k, v := range record {
		cloned[k] = v
	}
	cloned["message"] = msg
	if entryID != "" {
		cloned["_entryId"] = entryID
	}
	return cloned
}

func trimLiveUserMessage(msg map[string]any, prefix string, dropImages int) map[string]any {
	cloned := make(map[string]any, len(msg))
	for k, v := range msg {
		cloned[k] = v
	}
	content := msg["content"]
	if _, isString := content.(string); isString {
		cloned["content"] = prefix
		return cloned
	}
	blocks, ok := jsonutil.Slice(content)
	if !ok {
		cloned["content"] = prefix
		return cloned
	}
	totalImages := 0
	for _, raw := range blocks {
		block, ok := jsonutil.Map(raw)
		if ok && jsonutil.Str(block, "type") == "image" {
			totalImages++
		}
	}
	keepImages := totalImages - dropImages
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
		default:
			newBlocks = append(newBlocks, block)
		}
	}
	if !wroteText {
		newBlocks = append([]any{map[string]any{"type": "text", "text": prefix}}, newBlocks...)
	}
	cloned["content"] = newBlocks
	return cloned
}

// handleChatUserMessageEnd publishes (or suppresses/trims) a live user
// message_end event and notifies the chat runtime.
func (s *Slot) handleChatUserMessageEnd(record map[string]any, msg map[string]any) {
	if s.chat == nil || msg == nil || jsonutil.Str(msg, "role") != "user" {
		return
	}
	match, _, set := s.takeUserChatMatch()
	if !set {
		match = s.chat.PeekNativeUser(ContentText(msg["content"]))
	}
	entryID := s.ResolveMessageEntryID(msg)
	if match != nil && match.Suppress {
		s.eventBuffer.ExpectPromptEcho("")
		s.chat.FinalizeNativeUser(match, entryID, "")
		return
	}
	displayMsg := msg
	if match != nil && match.TrimPrefix != "" {
		displayMsg = trimLiveUserMessage(msg, match.TrimPrefix, match.TrimPostImages)
	}
	emitRecord := copyRecordWithMessage(record, displayMsg, entryID)
	s.eventBuffer.OnEvent(emitRecord, s.SessionID(), s.sendSessionEvent)
	if match != nil {
		s.chat.FinalizeNativeUser(match, entryID, "")
	}
}

// setChatMatchJSON is kept for tests that need deterministic marshaling.
func setChatMatchJSON(v any) []byte {
	raw, _ := json.Marshal(v)
	return raw
}

// RollbackStartingPosts removes posts registered for a prompt that did not
// start a fresh run.
func (c *SessionChat) RollbackStartingPosts(posts []*ChatPostEntry) {
	if c == nil {
		return
	}
	c.rollbackStartingPosts(posts)
}

// recallQueuedChatMessage removes one queued native message matching the
// recalled submission and re-queues the remaining messages in order.
func (s *Slot) recallQueuedChatMessage(submissionID, message, delivery string) bool {
	client := s.Client()
	if client == nil {
		return false
	}
	res, err := client.ClearQueue(context.Background())
	if err != nil {
		return false
	}
	steering := append([]string{}, res.Steering...)
	followUp := append([]string{}, res.FollowUp...)
	found := false
	if delivery == "steer" {
		for i, m := range steering {
			if m == message {
				steering = append(steering[:i], steering[i+1:]...)
				found = true
				break
			}
		}
	} else {
		for i, m := range followUp {
			if m == message {
				followUp = append(followUp[:i], followUp[i+1:]...)
				found = true
				break
			}
		}
	}
	for _, m := range steering {
		_, _ = client.Steer(context.Background(), m, nil)
	}
	for _, m := range followUp {
		_, _ = client.FollowUp(context.Background(), m, nil)
	}
	s.queueMu.Lock()
	s.pendingSteer = append([]string{}, steering...)
	s.pendingFollowU = append([]string{}, followUp...)
	s.queueMu.Unlock()
	return found
}

// HasStagedChatPost reports whether the branch still contains a chat post with
// the given submission id.
func HasStagedChatPost(branch []Entry, submissionID string) bool {
	for _, post := range stagedChatPosts(branch) {
		if post.SubmissionID == submissionID {
			return true
		}
	}
	return false
}
