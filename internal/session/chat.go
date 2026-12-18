package session

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"pimote/internal/protocol"
)

const (
	chatTypingTimeoutMS = 20_000
	chatMaxPendingBytes = 128 * 1024
	chatMaxQueuedPosts  = 64
	chatMaxQueuedBytes  = 32 * 1024 * 1024
	chatMaxStagedPosts  = 64
	chatMaxStagedBytes  = 32 * 1024 * 1024
	// MaxChatContentBytes bounds one chat post (message plus image payload).
	MaxChatContentBytes = 8 * 1024 * 1024

	sharedCountdownBaseWaitMS = 2400
	sharedCountdownWordWaitMS = 300
	sharedCountdownMaxWaitMS  = 60_000
)

// ChatOptions wires a SessionChat instance to the session slot.
type ChatOptions struct {
	ConnectedUsers   func() []string
	Busy             func() bool
	Streaming        func() bool
	Admit            func(func() error) error
	ReadBranch       func() []Entry
	SavePost         func(post *ChatPostEntry) (string, error)
	MarkHandled      func(submissionID string) error
	Start            func(starter *ChatPostEntry, context []*ChatPostEntry, onStarted func()) (string, error)
	Queue            func(post *ChatPostEntry, delivery string) (string, error)
	NativeQueueIDs   func() []string
	Recall           func(submissionID, message, delivery string) bool
	RotationDispatch func(users []string, archiveAfterReply bool)
	DoneRevision     func() string
	RotationPending  func(pending bool)
	PublishChat      func(snapshot protocol.SessionChatSnapshot)
	PublishMessage   func(message protocol.AgentMessage, clientMessageID string)
	ResolveImages    func(refs []string, maxBase64 int) ([]map[string]any, error)
	MapMessage       func(raw map[string]any) protocol.AgentMessage
	RecordSubmission func(submissionID string, shared bool)
}

type chatKickoff struct {
	protocol.ChatKickoff
	kind              string
	starter           *ChatPostEntry
	archiveAfterReply bool
	frozenBatch       []*ChatPostEntry
}

type runningSubmission struct {
	pending         protocol.ChatPendingMessage
	shared          *bool
	clientID        string
	clientMessageID string
	bytes           int
	queued          bool
	order           int64
	post            *ChatPostEntry
}

// NativeChatMatch describes how a live pi user message corresponds to chat
// posts registered (or queued) by Pimote.
type NativeChatMatch struct {
	Suppress       bool
	TrimPrefix     string
	TrimPostImages int
	Posts          []*ChatPostEntry
	RunningID      string
	kind           string
	running        *runningSubmission
}

// SessionChat is the Go port of Pimote's root-session multi-user chat state
// machine.
type SessionChat struct {
	options ChatOptions

	mu           sync.Mutex
	staged       []*ChatPostEntry
	running      map[string]*runningSubmission
	pending      []protocol.ChatPendingMessage
	queueSize    int
	postedInRun  map[string]*ChatPostEntry
	postedOrder  []string
	postedDirect bool
	kickoff      *chatKickoff
	committing   bool
	closed       bool
	timer        *time.Timer
	timerGen     uint64
	typingTimer  *time.Timer
	typing       map[string]int64
	timerAdmit   bool
	runNowAdmit  bool
	lastPub      string
	runningSeq   int64
}

// NewSessionChat constructs the chat state machine from the persisted branch.
func NewSessionChat(options ChatOptions) *SessionChat {
	if options.ConnectedUsers == nil {
		options.ConnectedUsers = func() []string { return nil }
	}
	if options.Busy == nil {
		options.Busy = func() bool { return false }
	}
	if options.Streaming == nil {
		options.Streaming = func() bool { return false }
	}
	if options.NativeQueueIDs == nil {
		options.NativeQueueIDs = func() []string { return nil }
	}
	c := &SessionChat{
		options:     options,
		running:     map[string]*runningSubmission{},
		typing:      map[string]int64{},
		pending:     []protocol.ChatPendingMessage{},
		postedInRun: map[string]*ChatPostEntry{},
	}
	if options.ReadBranch != nil {
		c.staged = stagedChatPosts(options.ReadBranch())
	}
	c.mu.Lock()
	c.restoreHeldStarterLocked()
	c.mu.Unlock()
	c.lastPub = c.encodeSnapshot(c.Snapshot())
	return c
}

func (c *SessionChat) encodeSnapshot(snap protocol.SessionChatSnapshot) string {
	raw, err := json.Marshal(snap)
	if err != nil {
		return ""
	}
	return string(raw)
}

// BlocksReap reports whether the chat holds pending state that should keep the
// session alive.
func (c *SessionChat) BlocksReap() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.committing || len(c.staged) > 0
}

// Snapshot returns the current chat snapshot.
func (c *SessionChat) Snapshot() protocol.SessionChatSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snapshotLocked()
}

func (c *SessionChat) snapshotLocked() protocol.SessionChatSnapshot {
	users := c.options.ConnectedUsers()
	unique := map[string]bool{}
	participants := make([]string, 0, len(users))
	for _, name := range users {
		if name == "" || unique[name] {
			continue
		}
		unique[name] = true
		participants = append(participants, name)
	}
	sort.Strings(participants)
	pending := make([]protocol.ChatPendingMessage, len(c.pending))
	copy(pending, c.pending)
	snap := protocol.SessionChatSnapshot{Participants: participants, Pending: pending}
	if len(c.typing) > 0 {
		names := make([]string, 0, len(c.typing))
		for name := range c.typing {
			names = append(names, name)
		}
		sort.Strings(names)
		snap.TypingUsers = names
	}
	if c.kickoff != nil {
		k := wireKickoff(c.kickoff, len(c.typing) > 0)
		snap.Kickoff = &k
	}
	return snap
}

func wireKickoff(k *chatKickoff, autoHeld bool) protocol.ChatKickoff {
	out := protocol.ChatKickoff{
		Held:        k.Held || autoHeld,
		ManualHeld:  k.Held,
		AutoHeld:    autoHeld,
		DeadlineMs:  k.DeadlineMs,
		StartedAtMs: k.StartedAtMs,
		PausedAtMs:  k.PausedAtMs,
		Error:       k.Error,
	}
	if k.Held {
		out.HeldBy = k.HeldBy
	}
	return out
}

// PublishSnapshot publishes the snapshot when it changed since the last emit.
func (c *SessionChat) PublishSnapshot() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	snap := c.snapshotLocked()
	encoded := c.encodeSnapshot(snap)
	if encoded == c.lastPub {
		c.mu.Unlock()
		return
	}
	c.lastPub = encoded
	c.mu.Unlock()
	if c.options.PublishChat != nil {
		c.options.PublishChat(snap)
	}
}

func contributionWords(text string) int {
	return len(strings.Fields(text))
}

func contributionDeadline(now int64, words int, deadline int64, hasDeadline bool) int64 {
	remaining := int64(sharedCountdownBaseWaitMS)
	if hasDeadline {
		remaining = deadline - now
		if remaining < 0 {
			remaining = 0
		}
	}
	total := remaining + int64(words)*sharedCountdownWordWaitMS
	if total > sharedCountdownMaxWaitMS {
		total = sharedCountdownMaxWaitMS
	}
	return now + total
}

func postBytes(post *ChatPostEntry) int {
	total := len(post.Message)
	for _, img := range post.Images {
		if data, ok := img["data"].(string); ok {
			total += len(data)
		}
	}
	return total
}

func newChatSubmissionID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return GenerateEntryID(map[string]bool{})
	}
	buf[6] = (buf[6] & 0x0f) | 0x40
	buf[8] = (buf[8] & 0x3f) | 0x80
	h := hex.EncodeToString(buf[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

func (c *SessionChat) postedRow(post *ChatPostEntry, entryID string) protocol.AgentMessage {
	raw := userMessageForPost(post)
	var msg protocol.AgentMessage
	if c.options.MapMessage != nil {
		msg = c.options.MapMessage(raw)
	} else {
		msg = protocol.AgentMessage{Role: "user", Content: []protocol.MessageContent{}}
	}
	msg.EntryID = entryID
	msg.SubmissionID = post.SubmissionID
	msg.Username = post.Username
	return msg
}

// Submit posts a chat message. It returns the saved custom entry id when a
// post was staged, or "" for queued/streaming submissions.
func (c *SessionChat) Submit(command protocol.SubmitChatMessageCommand, username, clientID string, assertAttached func()) (string, error) {
	var images []map[string]any
	if len(command.Images) > 0 {
		remaining := MaxChatContentBytes - len(command.Message)
		if remaining <= 0 {
			return "", errors.New("Chat message is too large")
		}
		if c.options.ResolveImages != nil {
			resolved, err := c.options.ResolveImages(command.Images, remaining)
			if err != nil {
				return "", err
			}
			images = resolved
		}
	}
	participants := c.Snapshot().Participants
	shared := len(participants) > 1
	post := &ChatPostEntry{
		SubmissionID: newChatSubmissionID(),
		Username:     username,
		Shared:       &shared,
		Message:      command.Message,
		Delivery:     string(command.Delivery),
		Timestamp:    float64(time.Now().UnixMilli()),
		Images:       images,
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return "", errors.New("session surface is closed")
	}
	if assertAttached != nil {
		assertAttached()
	}
	if postBytes(post) > MaxChatContentBytes {
		return "", errors.New("Chat message is too large")
	}
	delivery := string(command.Delivery)
	if delivery != "nextTurn" && c.options.Streaming() {
		outcome, err := c.queuePost(post, delivery, clientID, command.ClientMessageID)
		if err != nil {
			return "", err
		}
		if outcome == "aborted" {
			return "", errors.New("The run stopped before the chat message was queued")
		}
		if outcome != "idle" {
			return "", nil
		}
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", errors.New("session surface is closed")
	}
	c.mu.Unlock()
	archiveAfterReply := command.ArchiveAfterReplyRevision != "" && c.options.DoneRevision != nil &&
		command.ArchiveAfterReplyRevision == c.options.DoneRevision()
	reserveStarter := delivery == "nextTurn"
	c.mu.Lock()
	if c.kickoff != nil {
		reserveStarter = false
	}
	c.mu.Unlock()
	entryID, err := c.post(post, reserveStarter, command.ClientMessageID)
	if err != nil {
		return "", err
	}
	now := time.Now().UnixMilli()
	c.mu.Lock()
	kickoff := c.kickoff
	replaceRestored := kickoff != nil && kickoff.kind == "restored" && len(kickoff.frozenBatch) == 0 && !shared
	if delivery != "nextTurn" && (kickoff == nil || replaceRestored) {
		deadline := now
		if shared {
			deadline = contributionDeadline(now, contributionWords(post.Message), 0, false)
		}
		nk := &chatKickoff{
			ChatKickoff: protocol.ChatKickoff{
				Held:        false,
				StartedAtMs: now,
				DeadlineMs:  deadline,
			},
			kind:              "solo",
			starter:           post,
			archiveAfterReply: archiveAfterReply,
		}
		if shared {
			nk.kind = "shared"
		}
		if len(c.typing) > 0 {
			p := now
			nk.PausedAtMs = &p
		}
		c.kickoff = nk
		if !shared && len(c.typing) == 0 && !c.options.Busy() {
			c.mu.Unlock()
			c.commit(nk)
			return entryID, nil
		}
	} else if kickoff != nil && len(kickoff.frozenBatch) == 0 &&
		(kickoff.kind == "shared" || (kickoff.kind == "restored" && shared)) {
		base := now
		if kickoff.PausedAtMs != nil {
			base = *kickoff.PausedAtMs
		}
		kickoff.DeadlineMs = contributionDeadline(base, contributionWords(post.Message), kickoff.DeadlineMs, true)
	}
	c.mu.Unlock()
	c.PublishSnapshot()
	c.schedule()
	return entryID, nil
}

// SharedAtSubmission reports whether the submission was delivered while chat
// was shared. The second result is false when the submission is unknown.
func (c *SessionChat) SharedAtSubmission(submissionID string) (bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if post, ok := c.postedInRun[submissionID]; ok {
		if post.Shared != nil {
			return *post.Shared, true
		}
		return false, true
	}
	if entry, ok := c.running[submissionID]; ok {
		if entry.shared != nil {
			return *entry.shared, true
		}
		return false, true
	}
	return false, false
}

// QueuedDraft returns the client and message text for a queued submission.
func (c *SessionChat) QueuedDraft(submissionID string) (string, string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.running[submissionID]
	if !ok {
		return "", "", false
	}
	return entry.clientID, entry.pending.Message, true
}

// Recall removes a queued submission owned by username.
func (c *SessionChat) Recall(submissionID, username string) error {
	c.mu.Lock()
	entry, ok := c.running[submissionID]
	if !ok || entry.pending.Username != username {
		c.mu.Unlock()
		return errors.New("Chat message is no longer recallable by this user")
	}
	message := entry.pending.Message
	delivery := string(entry.pending.Delivery)
	c.mu.Unlock()
	if c.options.Recall == nil || !c.options.Recall(submissionID, message, delivery) {
		return errors.New("Chat message is no longer recallable by this user")
	}
	c.mu.Lock()
	delete(c.running, submissionID)
	c.mu.Unlock()
	c.refreshQueue(0, true)
	return nil
}

// SetTyping updates a participant's typing hold.
func (c *SessionChat) SetTyping(username string, typing bool) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return errors.New("session surface is closed")
	}
	if typing {
		c.typing[username] = time.Now().UnixMilli() + chatTypingTimeoutMS
	} else {
		delete(c.typing, username)
	}
	c.mu.Unlock()
	c.refreshTypingHold()
	return nil
}

// Hold manually holds or releases the current kickoff.
func (c *SessionChat) Hold(held bool, username string) error {
	c.mu.Lock()
	kickoff := c.kickoff
	if kickoff == nil {
		c.mu.Unlock()
		return errors.New("No chat kickoff is waiting")
	}
	kickoff.Held = held
	if held {
		kickoff.HeldBy = username
	} else {
		kickoff.HeldBy = ""
	}
	c.mu.Unlock()
	c.PublishSnapshot()
	c.schedule()
	return nil
}

// RequestRunNow admits and commits the current kickoff immediately.
func (c *SessionChat) RequestRunNow(assertAttached func()) error {
	c.mu.Lock()
	starter := c.kickoff
	if c.runNowAdmit {
		c.mu.Unlock()
		return errors.New("A chat kickoff request is already waiting")
	}
	if starter == nil {
		c.mu.Unlock()
		return errors.New("No chat kickoff is waiting")
	}
	c.runNowAdmit = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.runNowAdmit = false
		c.mu.Unlock()
	}()
	admit := c.options.Admit
	if admit == nil {
		admit = func(action func() error) error { return action() }
	}
	return admit(func() error {
		if assertAttached != nil {
			assertAttached()
		}
		c.mu.Lock()
		kickoff := c.kickoff
		if kickoff == nil || kickoff.starter != starter.starter {
			c.mu.Unlock()
			return errors.New("The chat kickoff changed before Run now was admitted")
		}
		c.mu.Unlock()
		return c.runNow(kickoff)
	})
}

func (c *SessionChat) runNow(kickoff *chatKickoff) error {
	if c.options.Busy() {
		return errors.New("Wait for the current run to finish")
	}
	c.mu.Lock()
	c.typing = map[string]int64{}
	if c.typingTimer != nil {
		c.typingTimer.Stop()
		c.typingTimer = nil
	}
	clone := *kickoff
	clone.Held = false
	clone.HeldBy = ""
	clone.PausedAtMs = nil
	clone.DeadlineMs = time.Now().UnixMilli()
	clone.Error = ""
	c.mu.Unlock()
	c.commit(&clone)
	return nil
}

// RefreshQueue updates the pending queue snapshot from the native queue size.
func (c *SessionChat) RefreshQueue(size int) {
	c.refreshQueue(size, false)
}

func (c *SessionChat) refreshQueue(size int, useCurrent bool) {
	ids := c.options.NativeQueueIDs()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	previous := c.queueSize
	if useCurrent {
		size = previous
	} else {
		c.queueSize = size
	}
	rotationCall := 0
	if size > previous {
		rotationCall = 1
	} else if size < previous {
		if len(c.staged) == 0 && c.queueSize == 0 {
			rotationCall = -1
		}
	}
	pending := make([]protocol.ChatPendingMessage, 0, len(ids))
	for _, id := range ids {
		if submission, ok := c.running[id]; ok {
			submission.queued = true
			pending = append(pending, submission.pending)
		}
	}
	c.pending = pending
	c.mu.Unlock()
	if rotationCall != 0 && c.options.RotationPending != nil {
		c.options.RotationPending(rotationCall == 1)
	}
	c.PublishSnapshot()
}

// PersistMessage mirrors patched pi's message_persisted hook for submission
// attributed messages.
func (c *SessionChat) PersistMessage(entryID string, message map[string]any, submissionID, username string) {
	c.mu.Lock()
	if posted, ok := c.postedInRun[submissionID]; ok {
		delete(c.postedInRun, submissionID)
		c.removePostedIDLocked(posted)
		clearRotation := c.clearPendingNeededLocked()
		c.mu.Unlock()
		if clearRotation && c.options.RotationPending != nil {
			c.options.RotationPending(false)
		}
		if c.options.PublishMessage != nil {
			c.options.PublishMessage(c.postedRow(posted, entryID), "")
		}
		if c.options.RecordSubmission != nil {
			shared := len(c.Snapshot().Participants) > 1
			if posted.Shared != nil {
				shared = *posted.Shared
			}
			c.options.RecordSubmission(submissionID, shared)
		}
		return
	}
	running := c.running[submissionID]
	delete(c.running, submissionID)
	c.mu.Unlock()
	var mapped protocol.AgentMessage
	if c.options.MapMessage != nil && message != nil {
		mapped = c.options.MapMessage(message)
	} else {
		mapped = protocol.AgentMessage{Role: "user", Content: []protocol.MessageContent{}}
	}
	mapped.EntryID = entryID
	mapped.SubmissionID = submissionID
	mapped.Username = username
	clientMessageID := ""
	if running != nil {
		clientMessageID = running.clientMessageID
	}
	if c.options.PublishMessage != nil {
		c.options.PublishMessage(mapped, clientMessageID)
	}
	if c.options.RecordSubmission != nil {
		shared := len(c.Snapshot().Participants) > 1
		if running != nil && running.shared != nil {
			shared = *running.shared
		}
		c.options.RecordSubmission(submissionID, shared)
	}
}

// Settle clears per-run bookkeeping when the agent settles.
func (c *SessionChat) Settle() {
	ids := c.options.NativeQueueIDs()
	queued := map[string]bool{}
	for _, id := range ids {
		queued[id] = true
	}
	c.mu.Lock()
	for id, submission := range c.running {
		if submission.queued && !queued[id] {
			delete(c.running, id)
		}
	}
	undelivered := len(c.postedInRun) > 0
	c.postedInRun = map[string]*ChatPostEntry{}
	c.postedOrder = nil
	c.postedDirect = false
	if undelivered && c.kickoff == nil {
		c.restoreHeldStarterLocked()
	}
	c.mu.Unlock()
	c.refreshQueue(0, true)
	c.schedule()
}

// ContextForDirectPrompt returns staged posts a direct prompt may carry as
// next-turn context.
func (c *SessionChat) ContextForDirectPrompt() []*ChatPostEntry {
	if c.options.Busy() {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kickoff != nil || c.committing || len(c.staged) == 0 {
		return nil
	}
	out := make([]*ChatPostEntry, 0, len(c.staged))
	for _, post := range c.staged {
		if _, posted := c.postedInRun[post.SubmissionID]; posted {
			continue
		}
		out = append(out, post)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// RegisterStartingPosts marks posts as delivered by an imminent prompt.
func (c *SessionChat) RegisterStartingPosts(posts []*ChatPostEntry, directSender string, archiveAfterReply bool) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.postedDirect = directSender != ""
	users := make([]string, 0, len(posts)+1)
	seen := map[string]bool{}
	if directSender != "" {
		seen[directSender] = true
		users = append(users, directSender)
	}
	for _, post := range posts {
		if _, exists := c.postedInRun[post.SubmissionID]; !exists {
			c.postedOrder = append(c.postedOrder, post.SubmissionID)
		}
		c.postedInRun[post.SubmissionID] = post
		if post.Username != "" && !seen[post.Username] {
			seen[post.Username] = true
			users = append(users, post.Username)
		}
	}
	c.mu.Unlock()
	if c.options.RotationDispatch != nil {
		c.options.RotationDispatch(users, archiveAfterReply && len(posts) == 1)
	}
}

func (c *SessionChat) rollbackStartingPosts(posts []*ChatPostEntry) {
	c.mu.Lock()
	for _, post := range posts {
		if _, ok := c.postedInRun[post.SubmissionID]; ok {
			delete(c.postedInRun, post.SubmissionID)
		}
	}
	filtered := c.postedOrder[:0]
	for _, id := range c.postedOrder {
		if _, ok := c.postedInRun[id]; ok {
			filtered = append(filtered, id)
		}
	}
	c.postedOrder = filtered
	if len(c.postedOrder) == 0 {
		c.postedDirect = false
	}
	c.mu.Unlock()
}

// ResetBranch reloads staged posts from the current branch.
func (c *SessionChat) ResetBranch() {
	c.mu.Lock()
	c.cancelTimerLocked()
	hadPosts := len(c.staged) > 0
	c.mu.Unlock()
	var branch []Entry
	if c.options.ReadBranch != nil {
		branch = c.options.ReadBranch()
	}
	staged := stagedChatPosts(branch)
	c.mu.Lock()
	c.staged = staged
	if len(staged) > 0 {
		c.mu.Unlock()
		if c.options.RotationPending != nil {
			c.options.RotationPending(true)
		}
		c.mu.Lock()
	} else if hadPosts {
		if !c.clearPendingNeededLocked() {
			// nothing to publish
		} else {
			c.mu.Unlock()
			if c.options.RotationPending != nil {
				c.options.RotationPending(false)
			}
			c.mu.Lock()
		}
	}
	c.restoreHeldStarterLocked()
	c.mu.Unlock()
	c.PublishSnapshot()
}

// Close stops timers and rejects future operations.
func (c *SessionChat) Close() {
	c.mu.Lock()
	c.closed = true
	c.cancelTimerLocked()
	if c.typingTimer != nil {
		c.typingTimer.Stop()
		c.typingTimer = nil
	}
	c.mu.Unlock()
}

func (c *SessionChat) refreshTypingHold() {
	now := time.Now().UnixMilli()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	kickoff := c.kickoff
	if kickoff != nil && len(c.typing) > 0 && kickoff.PausedAtMs == nil {
		p := now
		kickoff.PausedAtMs = &p
	} else if kickoff != nil && len(c.typing) == 0 && kickoff.PausedAtMs != nil {
		duration := now - *kickoff.PausedAtMs
		kickoff.PausedAtMs = nil
		kickoff.DeadlineMs += duration
		kickoff.StartedAtMs += duration
	}
	if c.typingTimer != nil {
		c.typingTimer.Stop()
		c.typingTimer = nil
	}
	if len(c.typing) > 0 {
		minExpiry := int64(1<<62 - 1)
		for _, expires := range c.typing {
			if expires < minExpiry {
				minExpiry = expires
			}
		}
		delay := minExpiry - now
		if delay < 0 {
			delay = 0
		}
		c.typingTimer = time.AfterFunc(time.Duration(delay)*time.Millisecond, c.expireTyping)
	}
	c.mu.Unlock()
	c.PublishSnapshot()
	c.schedule()
}

func (c *SessionChat) expireTyping() {
	now := time.Now().UnixMilli()
	c.mu.Lock()
	for username, expires := range c.typing {
		if expires <= now {
			delete(c.typing, username)
		}
	}
	c.mu.Unlock()
	c.refreshTypingHold()
}

func (c *SessionChat) queuePost(post *ChatPostEntry, delivery, clientID, clientMessageID string) (string, error) {
	mapped := c.postedRow(post, "")
	var images []string
	for _, block := range mapped.Content {
		if block.Type == "image" && block.Image != nil && block.Image.URL != "" {
			images = append(images, block.Image.URL)
		}
	}
	pending := protocol.ChatPendingMessage{
		SubmissionID: post.SubmissionID,
		Username:     post.Username,
		Message:      post.Message,
		Delivery:     protocol.ChatDelivery(delivery),
		Images:       images,
	}
	bytes := postBytes(post)
	c.mu.Lock()
	queuedBytes := bytes
	for _, current := range c.pending {
		if entry, ok := c.running[current.SubmissionID]; ok {
			queuedBytes += entry.bytes
		}
	}
	wireBytes := 0
	for _, current := range c.pending {
		if raw, err := json.Marshal(current); err == nil {
			wireBytes += len(raw)
		}
	}
	if raw, err := json.Marshal(pending); err == nil {
		wireBytes += len(raw)
	}
	if len(c.pending) >= chatMaxQueuedPosts || queuedBytes > chatMaxQueuedBytes || wireBytes > chatMaxPendingBytes {
		c.mu.Unlock()
		return "", errors.New("Chat queue is full")
	}
	c.runningSeq++
	submission := &runningSubmission{
		pending:         pending,
		shared:          post.Shared,
		clientID:        clientID,
		clientMessageID: clientMessageID,
		bytes:           bytes,
		queued:          false,
		order:           c.runningSeq,
		post:            post,
	}
	c.running[post.SubmissionID] = submission
	c.mu.Unlock()
	var outcome string
	var err error
	if c.options.Queue != nil {
		outcome, err = c.options.Queue(post, delivery)
	} else {
		err = errors.New("Chat queue is unavailable")
	}
	if err != nil {
		c.mu.Lock()
		delete(c.running, post.SubmissionID)
		c.mu.Unlock()
		c.refreshQueue(0, true)
		return "", err
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if outcome == "queued" && !closed && c.options.RotationDispatch != nil {
		c.options.RotationDispatch([]string{post.Username}, false)
	}
	if outcome != "queued" {
		c.mu.Lock()
		delete(c.running, post.SubmissionID)
		c.mu.Unlock()
	}
	c.refreshQueue(0, true)
	return outcome, nil
}

func (c *SessionChat) post(post *ChatPostEntry, reserveStarter bool, clientMessageID string) (string, error) {
	postLimit := chatMaxStagedPosts
	byteLimit := chatMaxStagedBytes
	if reserveStarter {
		postLimit--
		byteLimit -= MaxChatContentBytes
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", errors.New("session surface is closed")
	}
	totalBytes := postBytes(post)
	for _, item := range c.staged {
		totalBytes += postBytes(item)
	}
	if len(c.staged) >= postLimit || totalBytes > byteLimit {
		c.mu.Unlock()
		return "", errors.New("Next-run chat batch is full")
	}
	c.mu.Unlock()
	var entryID string
	var err error
	if c.options.SavePost != nil {
		entryID, err = c.options.SavePost(post)
	} else {
		entryID = GenerateEntryID(map[string]bool{})
	}
	if err != nil {
		return "", err
	}
	post.EntryID = entryID
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", errors.New("session surface is closed")
	}
	c.staged = append(c.staged, post)
	c.mu.Unlock()
	if c.options.RotationPending != nil {
		c.options.RotationPending(true)
	}
	if c.options.PublishMessage != nil {
		c.options.PublishMessage(c.postedRow(post, entryID), clientMessageID)
	}
	return entryID, nil
}

func (c *SessionChat) removePost(post *ChatPostEntry) {
	c.mu.Lock()
	filtered := make([]*ChatPostEntry, 0, len(c.staged))
	for _, item := range c.staged {
		if item == post || item.SubmissionID == post.SubmissionID {
			continue
		}
		filtered = append(filtered, item)
	}
	c.staged = filtered
	clearRotation := c.clearPendingNeededLocked()
	c.mu.Unlock()
	if clearRotation && c.options.RotationPending != nil {
		c.options.RotationPending(false)
	}
}

func (c *SessionChat) removePostedIDLocked(post *ChatPostEntry) {
	filtered := make([]*ChatPostEntry, 0, len(c.staged))
	for _, item := range c.staged {
		if item == post || item.SubmissionID == post.SubmissionID {
			continue
		}
		filtered = append(filtered, item)
	}
	c.staged = filtered
}

func (c *SessionChat) clearPendingNeededLocked() bool {
	return len(c.staged) == 0 && c.queueSize == 0
}

func (c *SessionChat) restoreHeldStarterLocked() {
	var starter *ChatPostEntry
	for _, post := range c.staged {
		if post.Delivery != "nextTurn" {
			if _, posted := c.postedInRun[post.SubmissionID]; !posted {
				starter = post
				break
			}
		}
	}
	if starter == nil {
		c.kickoff = nil
		return
	}
	k := &chatKickoff{
		ChatKickoff: protocol.ChatKickoff{
			Held:        true,
			StartedAtMs: int64(starter.Timestamp),
			DeadlineMs:  time.Now().UnixMilli(),
		},
		kind:    "restored",
		starter: starter,
	}
	if len(c.typing) > 0 {
		p := time.Now().UnixMilli()
		k.PausedAtMs = &p
	}
	c.kickoff = k
}

func (c *SessionChat) requireKickoffLocked() (*chatKickoff, error) {
	if c.kickoff == nil {
		return nil, errors.New("No chat kickoff is waiting")
	}
	return c.kickoff, nil
}

func (c *SessionChat) cancelTimerLocked() {
	c.timerGen++
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
}

func (c *SessionChat) schedule() {
	c.mu.Lock()
	c.cancelTimerLocked()
	if c.closed || c.timerAdmit || c.kickoff == nil || c.kickoff.Held || len(c.typing) > 0 || c.kickoff.Error != "" || c.options.Busy() {
		c.mu.Unlock()
		return
	}
	kickoff := c.kickoff
	delay := kickoff.DeadlineMs - time.Now().UnixMilli()
	if delay < 0 {
		delay = 0
	}
	gen := c.timerGen
	c.timer = time.AfterFunc(time.Duration(delay)*time.Millisecond, func() {
		c.onTimer(gen, kickoff)
	})
	c.mu.Unlock()
}

func (c *SessionChat) onTimer(gen uint64, kickoff *chatKickoff) {
	c.mu.Lock()
	if c.closed || gen != c.timerGen || c.timerAdmit {
		c.mu.Unlock()
		return
	}
	c.timerAdmit = true
	c.mu.Unlock()
	admit := c.options.Admit
	if admit == nil {
		admit = func(action func() error) error { return action() }
	}
	err := admit(func() error {
		if c.closed {
			return nil
		}
		c.mu.Lock()
		ok := !c.closed && c.kickoff == kickoff && !kickoff.Held && len(c.typing) == 0 && time.Now().UnixMilli() >= kickoff.DeadlineMs
		c.mu.Unlock()
		if !ok || c.options.Busy() {
			return nil
		}
		c.commit(kickoff)
		return nil
	})
	if err != nil && !c.isClosed() {
		slog.Error("[SessionChat] Could not start the chat batch:", "err", err)
	}
	c.mu.Lock()
	c.timerAdmit = false
	c.mu.Unlock()
	c.schedule()
}

func (c *SessionChat) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *SessionChat) commit(kickoff *chatKickoff) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.cancelTimerLocked()
	c.committing = true
	c.kickoff = nil
	c.mu.Unlock()
	c.PublishSnapshot()
	c.mu.Lock()
	batch := kickoff.frozenBatch
	if batch == nil {
		batch = make([]*ChatPostEntry, 0, len(c.staged))
		for _, post := range c.staged {
			if _, posted := c.postedInRun[post.SubmissionID]; !posted {
				batch = append(batch, post)
			}
		}
	}
	contextPosts := make([]*ChatPostEntry, 0, len(batch))
	for _, post := range batch {
		if post == kickoff.starter || (kickoff.starter != nil && post.SubmissionID == kickoff.starter.SubmissionID) {
			continue
		}
		contextPosts = append(contextPosts, post)
	}
	c.mu.Unlock()
	var outcome string
	var err error
	if kickoff.starter == nil {
		outcome, err = "handled", nil
	} else if c.options.Start != nil {
		outcome, err = c.options.Start(kickoff.starter, contextPosts, func() {
			c.RegisterStartingPosts(batch, "", kickoff.archiveAfterReply)
		})
	} else {
		err = errors.New("Chat kickoff failed")
	}
	if err != nil {
		c.rollbackStartingPosts(batch)
		if !c.isClosed() {
			message := err.Error()
			if message == "" {
				message = "Chat kickoff failed"
			}
			if len(message) > 1024 {
				message = message[:1024]
			}
			c.mu.Lock()
			clone := *kickoff
			clone.frozenBatch = batch
			clone.Error = message
			c.kickoff = &clone
			c.mu.Unlock()
			c.PublishSnapshot()
		}
		c.mu.Lock()
		c.committing = false
		c.mu.Unlock()
		return
	}
	if c.isClosed() {
		c.mu.Lock()
		c.committing = false
		c.mu.Unlock()
		return
	}
	switch outcome {
	case "handled":
		c.rollbackStartingPosts(batch)
		if kickoff.starter != nil {
			if c.options.MarkHandled != nil {
				_ = c.options.MarkHandled(kickoff.starter.SubmissionID)
			}
			c.removePost(kickoff.starter)
		}
	case "started":
	default:
		err = errors.New("Chat kickoff did not start a fresh run")
		c.rollbackStartingPosts(batch)
		if !c.isClosed() {
			c.mu.Lock()
			clone := *kickoff
			clone.frozenBatch = batch
			clone.Error = err.Error()
			c.kickoff = &clone
			c.mu.Unlock()
			c.PublishSnapshot()
		}
		c.mu.Lock()
		c.committing = false
		c.mu.Unlock()
		return
	}
	c.mu.Lock()
	c.restoreHeldStarterLocked()
	c.committing = false
	c.mu.Unlock()
	c.PublishSnapshot()
}

// PeekNativeUser classifies a live pi user message against active chat posts
// without mutating any state.
func (c *SessionChat) PeekNativeUser(text string) *NativeChatMatch {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.postedOrder) > 0 {
		posts := make([]*ChatPostEntry, 0, len(c.postedOrder))
		messages := make([]string, 0, len(c.postedOrder))
		for _, id := range c.postedOrder {
			if post, ok := c.postedInRun[id]; ok {
				posts = append(posts, post)
				messages = append(messages, post.Message)
			}
		}
		if len(posts) > 0 {
			joined := strings.Join(messages, ChatPromptSeparator)
			if !c.postedDirect && text == joined {
				return &NativeChatMatch{Suppress: true, Posts: posts, kind: "batch"}
			}
			suffix := ChatPromptSeparator + joined
			if c.postedDirect && strings.HasSuffix(text, suffix) && len(text) > len(suffix) {
				prefix := text[:len(text)-len(suffix)]
				imageCount := 0
				for _, post := range posts {
					imageCount += len(post.Images)
				}
				return &NativeChatMatch{
					Suppress:       false,
					TrimPrefix:     prefix,
					TrimPostImages: imageCount,
					Posts:          posts,
					kind:           "direct",
				}
			}
		}
	}
	var best *runningSubmission
	for _, submission := range c.running {
		if submission.pending.Message != text {
			continue
		}
		if best == nil ||
			(submission.queued && !best.queued) ||
			(submission.queued == best.queued && submission.order < best.order) {
			best = submission
		}
	}
	if best != nil {
		return &NativeChatMatch{
			Suppress:  true,
			RunningID: best.pending.SubmissionID,
			kind:      "running",
			running:   best,
		}
	}
	return nil
}

// FinalizeNativeUser applies a matched live user message once its persisted
// entry id is known.
func (c *SessionChat) FinalizeNativeUser(match *NativeChatMatch, entryID, clientMessageID string) {
	if match == nil {
		return
	}
	switch match.kind {
	case "batch", "direct":
		posts := make([]*ChatPostEntry, 0, len(match.Posts))
		clearRotation := false
		c.mu.Lock()
		for _, post := range match.Posts {
			if current, ok := c.postedInRun[post.SubmissionID]; ok && current == post {
				delete(c.postedInRun, post.SubmissionID)
			}
			kept := c.staged[:0]
			for _, item := range c.staged {
				if item != post && item.SubmissionID != post.SubmissionID {
					kept = append(kept, item)
				}
			}
			c.staged = kept
			posts = append(posts, post)
		}
		filteredOrder := c.postedOrder[:0]
		for _, id := range c.postedOrder {
			if _, ok := c.postedInRun[id]; ok {
				filteredOrder = append(filteredOrder, id)
			}
		}
		c.postedOrder = filteredOrder
		if len(c.postedOrder) == 0 {
			c.postedDirect = false
		}
		clearRotation = c.clearPendingNeededLocked()
		c.mu.Unlock()
		if clearRotation && c.options.RotationPending != nil {
			c.options.RotationPending(false)
		}
		for _, post := range posts {
			id := entryID
			if id == "" {
				id = post.EntryID
			}
			if c.options.PublishMessage != nil {
				c.options.PublishMessage(c.postedRow(post, id), "")
			}
			if c.options.RecordSubmission != nil {
				shared := len(c.Snapshot().Participants) > 1
				if post.Shared != nil {
					shared = *post.Shared
				}
				c.options.RecordSubmission(post.SubmissionID, shared)
			}
		}
	case "running":
		c.mu.Lock()
		running := match.running
		if running != nil {
			if current, ok := c.running[running.pending.SubmissionID]; ok && current == running {
				delete(c.running, running.pending.SubmissionID)
			}
		}
		c.mu.Unlock()
		if running == nil {
			return
		}
		post := running.post
		if post == nil {
			post = &ChatPostEntry{SubmissionID: running.pending.SubmissionID, Username: running.pending.Username, Message: running.pending.Message, Delivery: string(running.pending.Delivery), Shared: running.shared}
		}
		if c.options.PublishMessage != nil {
			c.options.PublishMessage(c.postedRow(post, entryID), clientMessageID)
		}
		if c.options.RecordSubmission != nil {
			shared := len(c.Snapshot().Participants) > 1
			if running.shared != nil {
				shared = *running.shared
			}
			c.options.RecordSubmission(post.SubmissionID, shared)
		}
		c.refreshQueue(0, true)
	}
}
