package session

import (
	"context"
	"errors"
	"sort"
	"time"
)

type chatQueuedNativeEntry struct {
	SubmissionID string
	ClientID     string
	Text         string
	Delivery     string // "steer" or "followUp"
	Order        int64
}

// chatQueuedNativeEntries returns chat submissions currently in pi's queue.
func (s *Slot) chatQueuedNativeEntries() []chatQueuedNativeEntry {
	if s == nil || s.chat == nil {
		return nil
	}
	c := s.chat
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	pendingIDs := map[string]bool{}
	list := make([]chatQueuedNativeEntry, 0, len(c.pending))
	for _, pending := range c.pending {
		entry := c.running[pending.SubmissionID]
		if entry == nil {
			continue
		}
		pendingIDs[pending.SubmissionID] = true
		list = append(list, chatQueuedNativeEntry{
			SubmissionID: pending.SubmissionID,
			ClientID:     entry.clientID,
			Text:         entry.pending.Message,
			Delivery:     string(entry.pending.Delivery),
			Order:        entry.order,
		})
	}
	// Include submissions that pi has queued but whose queue snapshot has not
	// refreshed yet.
	residual := make([]chatQueuedNativeEntry, 0)
	for id, entry := range c.running {
		if pendingIDs[id] || !entry.queued {
			continue
		}
		residual = append(residual, chatQueuedNativeEntry{
			SubmissionID: id,
			ClientID:     entry.clientID,
			Text:         entry.pending.Message,
			Delivery:     string(entry.pending.Delivery),
			Order:        entry.order,
		})
	}
	if len(residual) > 0 {
		sort.Slice(residual, func(i, j int) bool { return residual[i].Order < residual[j].Order })
		list = append(list, residual...)
	}
	return list
}

// IntendQueue records a client submission before pi queues it.
func (s *Slot) IntendQueue(kind string, clientID, text string) *QueueIntent {
	if s == nil || s.ownership == nil || clientID == "" {
		return nil
	}
	qk := QueueSteering
	if kind == "followUp" || kind == "follow_up" || kind == "blocking" {
		qk = QueueFollowUp
	}
	return s.ownership.Intend(qk, clientID, text)
}

// CancelQueueIntent drops an intent that pi did not queue.
func (s *Slot) CancelQueueIntent(intent *QueueIntent) {
	if s == nil || s.ownership == nil || intent == nil {
		return
	}
	s.ownership.Cancel(intent)
}

// SendToClient sends one event to an attached client observer if present.
func (s *Slot) SendToClient(clientID string, event any) bool {
	if s == nil || clientID == "" {
		return false
	}
	obs := s.Observer(clientID)
	if obs == nil || !obs.Attached {
		return false
	}
	return obs.Send(event)
}

// RestoreQueuedDrafts delivers any drafts held for an offline client.
func (s *Slot) RestoreQueuedDrafts(clientID string) {
	if s == nil || s.ownership == nil || clientID == "" {
		return
	}
	s.ownership.DeliverDrafts(clientID, func(texts QueueTexts) bool {
		return s.SendToClient(clientID, queueTextsEvent(s.id, texts))
	})
}

func (s *Slot) deliverDraftsToOthers(groups map[string]*QueueTexts, callerID string) {
	for sender, texts := range groups {
		if sender == callerID || texts == nil {
			continue
		}
		if len(texts.Steering) == 0 && len(texts.FollowUp) == 0 {
			continue
		}
		if !s.SendToClient(sender, queueTextsEvent(s.id, *texts)) {
			s.ownership.HoldDrafts(sender, *texts)
		}
	}
}

func appendDraft(group *QueueTexts, kind QueueKind, text string) *QueueTexts {
	if group == nil {
		group = &QueueTexts{}
	}
	if kind == QueueSteering {
		group.Steering = append(group.Steering, text)
	} else {
		group.FollowUp = append(group.FollowUp, text)
	}
	return group
}

func takeOwnerEntry(entries *[]OwnedEntry, text string) *OwnedEntry {
	return takeFirstOwned(entries, func(candidate OwnedEntry) bool {
		return candidate.Text == text
	})
}

// DrainQueues clears the pending queues, attributes the drained messages to
// their senders and returns the drafts that belong to clientID.
func (s *Slot) DrainQueues(clientID string, abort bool) (QueueTexts, error) {
	empty := QueueTexts{Steering: []string{}, FollowUp: []string{}}
	if s == nil {
		return empty, nil
	}
	client := s.Client()
	if client == nil {
		return empty, errSessionNotRunning
	}
	if abort {
		s.resolveAllPendingUI(nil)
	}
	owners := s.ownership.Snapshot()
	chatEntries := s.chatQueuedNativeEntries()
	s.ownership.BeginDiscard()
	res, err := client.ClearQueue(context.Background())
	s.ownership.EndDiscard()
	if err != nil {
		return empty, err
	}

	chatSteer := make([]chatQueuedNativeEntry, 0)
	chatFollow := make([]chatQueuedNativeEntry, 0)
	for _, entry := range chatEntries {
		if entry.Delivery == "steer" {
			chatSteer = append(chatSteer, entry)
		} else {
			chatFollow = append(chatFollow, entry)
		}
	}
	takeChat := func(list *[]chatQueuedNativeEntry, text string) *chatQueuedNativeEntry {
		entries := *list
		for i, entry := range entries {
			if entry.Text != text {
				continue
			}
			found := entry
			*list = append(entries[:i], entries[i+1:]...)
			return &found
		}
		return nil
	}

	groups := map[string]*QueueTexts{}
	legacySteerOwners := append([]OwnedEntry(nil), owners.Steering...)
	legacyFollowOwners := append([]OwnedEntry(nil), owners.FollowUp...)
	requeueSteer := make([]string, 0)
	requeueFollow := make([]string, 0)

	process := func(kind QueueKind, raw []string, chatList *[]chatQueuedNativeEntry, legacyOwners *[]OwnedEntry, requeue *[]string) {
		for _, text := range raw {
			if chatEntry := takeChat(chatList, text); chatEntry != nil {
				if abort {
					groups[chatEntry.ClientID] = appendDraft(groups[chatEntry.ClientID], kind, text)
				} else {
					*requeue = append(*requeue, text)
				}
				continue
			}
			sender := clientID
			entry := takeOwnerEntry(legacyOwners, text)
			outText := text
			if entry != nil {
				sender = entry.ClientID
				if entry.Text != "" {
					outText = entry.Text
				}
			}
			if sender != "" {
				groups[sender] = appendDraft(groups[sender], kind, outText)
			}
		}
	}
	process(QueueSteering, res.Steering, &chatSteer, &legacySteerOwners, &requeueSteer)
	process(QueueFollowUp, res.FollowUp, &chatFollow, &legacyFollowOwners, &requeueFollow)

	if !abort {
		for _, text := range requeueSteer {
			_, _ = client.Steer(context.Background(), text, nil)
		}
		for _, text := range requeueFollow {
			_, _ = client.FollowUp(context.Background(), text, nil)
		}
	}
	// Ownership only tracks legacy direct submissions; chat submissions are
	// resolved through chat queued drafts.
	s.ownership.SetOwners(nil, nil)
	s.deliverDraftsToOthers(groups, clientID)
	return queueTextsForClient(groups, clientID), nil
}

// DequeueSteeringMessage removes one legacy steering message by exact text and
// requeues every surviving message. It returns the removed message.
func (s *Slot) DequeueSteeringMessage(message string) QueueTexts {
	empty := QueueTexts{Steering: []string{}, FollowUp: []string{}}
	if s == nil {
		return empty
	}
	client := s.Client()
	if client == nil {
		return empty
	}
	owners := s.ownership.Snapshot()
	chatEntries := s.chatQueuedNativeEntries()
	chatSteer := make([]chatQueuedNativeEntry, 0)
	for _, entry := range chatEntries {
		if entry.Delivery == "steer" {
			chatSteer = append(chatSteer, entry)
		}
	}
	s.ownership.BeginDiscard()
	res, err := client.ClearQueue(context.Background())
	s.ownership.EndDiscard()
	if err != nil {
		return empty
	}
	chatFlags := make([]bool, len(res.Steering))
	for i, text := range res.Steering {
		for j := range chatSteer {
			if chatSteer[j].Text == text {
				chatFlags[i] = true
				chatSteer = append(chatSteer[:j], chatSteer[j+1:]...)
				break
			}
		}
	}
	removedIndex := -1
	for i := len(res.Steering) - 1; i >= 0; i-- {
		if res.Steering[i] == message && !chatFlags[i] {
			removedIndex = i
			break
		}
	}
	remainingSteer := make([]string, 0, len(res.Steering))
	for i, text := range res.Steering {
		if i == removedIndex {
			continue
		}
		remainingSteer = append(remainingSteer, text)
	}
	for _, text := range remainingSteer {
		_, _ = client.Steer(context.Background(), text, nil)
	}
	for _, text := range res.FollowUp {
		_, _ = client.FollowUp(context.Background(), text, nil)
	}
	// Preserve surviving legacy owners.
	nextSteer := append([]OwnedEntry(nil), owners.Steering...)
	if removedIndex != -1 {
		takeOwnerEntry(&nextSteer, message)
	}
	// Drop owners for messages chat matched (chat messages are not tracked).
	s.ownership.SetOwners(nextSteer, append([]OwnedEntry(nil), owners.FollowUp...))
	if removedIndex == -1 {
		return empty
	}
	return QueueTexts{Steering: []string{message}, FollowUp: []string{}}
}

// AbortWithDrafts drains pending queues and aborts the run, returning the
// caller's drafts even when the abort fails.
func (s *Slot) AbortWithDrafts(clientID string, timeoutSeconds int) (QueueTexts, error) {
	drafts, _ := s.DrainQueues(clientID, true)
	client := s.Client()
	if client == nil {
		return drafts, errSessionNotRunning
	}
	ctx := context.Background()
	var cancel context.CancelFunc
	if timeoutSeconds > 0 {
		ctx, cancel = context.WithTimeout(ctx, time.Duration(timeoutSeconds)*time.Second)
		defer cancel()
	}
	if err := client.Abort(ctx); err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return drafts, errors.New("abort_timeout")
		}
		return drafts, err
	}
	return drafts, nil
}
