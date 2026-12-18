package session

import (
	"sync"

	"pimote/internal/protocol"
)

// QueueKind names one of pi's two pending-input queues.
type QueueKind string

const (
	QueueSteering QueueKind = "steering"
	QueueFollowUp QueueKind = "followUp"
)

// QueueTexts holds queued message texts per pi queue kind.
type QueueTexts struct {
	Steering []string `json:"steering"`
	FollowUp []string `json:"followUp"`
}

// OwnedEntry is one queued message attributed to a submitting client.
type OwnedEntry struct {
	ClientID string
	Text     string
}

// QueueOwners holds queued entries in pi queue order per kind.
type QueueOwners struct {
	Steering []OwnedEntry
	FollowUp []OwnedEntry
}

// QueueIntent records one client submission before pi reports it queued.
type QueueIntent struct {
	Kind     QueueKind
	ClientID string
	Text     string
}

// QueueOwnership tracks which client submitted each message in pi's queues.
type QueueOwnership struct {
	mu               sync.Mutex
	owners           QueueOwners
	intents          []*QueueIntent
	discarding       bool
	undeliveredDraft map[string]*QueueTexts
}

// NewQueueOwnership creates an empty ownership ledger.
func NewQueueOwnership() *QueueOwnership {
	return &QueueOwnership{undeliveredDraft: map[string]*QueueTexts{}}
}

// Intend records a client submission before pi queues it. Callers cancel the
// intent when pi reports any outcome other than "queued".
func (q *QueueOwnership) Intend(kind QueueKind, clientID, text string) *QueueIntent {
	q.mu.Lock()
	defer q.mu.Unlock()
	intent := &QueueIntent{Kind: kind, ClientID: clientID, Text: text}
	q.intents = append(q.intents, intent)
	return intent
}

// Cancel drops one submission that pi did not queue.
func (q *QueueOwnership) Cancel(intent *QueueIntent) {
	if intent == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, candidate := range q.intents {
		if candidate == intent {
			q.intents = append(q.intents[:i], q.intents[i+1:]...)
			return
		}
	}
}

// BeginDiscard marks an explicit removal so syncFromPi preserves owner order.
func (q *QueueOwnership) BeginDiscard() {
	q.mu.Lock()
	q.discarding = true
	q.mu.Unlock()
}

// EndDiscard ends an explicit removal.
func (q *QueueOwnership) EndDiscard() {
	q.mu.Lock()
	q.discarding = false
	q.mu.Unlock()
}

func takeFirstOwned(items *[]OwnedEntry, matches func(OwnedEntry) bool) *OwnedEntry {
	list := *items
	for i, item := range list {
		if matches(item) {
			found := item
			copy(list[i:], list[i+1:])
			list[len(list)-1] = OwnedEntry{}
			*items = list[:len(list)-1]
			return &found
		}
	}
	return nil
}

func takeFirstIntent(items *[]*QueueIntent, matches func(*QueueIntent) bool) *QueueIntent {
	list := *items
	for i, item := range list {
		if item != nil && matches(item) {
			found := item
			copy(list[i:], list[i+1:])
			list[len(list)-1] = nil
			*items = list[:len(list)-1]
			return found
		}
	}
	return nil
}

// SyncFromPi reconciles owner entries with pi's current queue texts.
func (q *QueueOwnership) SyncFromPi(kind QueueKind, texts []string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	budget := map[string]int{}
	for _, text := range texts {
		budget[text]++
	}
	var owned []OwnedEntry
	if kind == QueueSteering {
		owned = q.owners.Steering
	} else {
		owned = q.owners.FollowUp
	}

	// Pi takes the earliest occurrence of a text but dequeues the latest one.
	survivors := make([]OwnedEntry, 0, len(owned))
	if q.discarding {
		for _, entry := range owned {
			count := budget[entry.Text]
			if count == 0 {
				continue
			}
			budget[entry.Text] = count - 1
			survivors = append(survivors, entry)
		}
	} else {
		for i := len(owned) - 1; i >= 0; i-- {
			entry := owned[i]
			count := budget[entry.Text]
			if count == 0 {
				continue
			}
			budget[entry.Text] = count - 1
			survivors = append(survivors, entry)
		}
		for l, r := 0, len(survivors)-1; l < r; l, r = l+1, r-1 {
			survivors[l], survivors[r] = survivors[r], survivors[l]
		}
	}

	additions := make([]OwnedEntry, 0, len(texts))
	if len(survivors) < len(texts) {
		for _, text := range texts[len(survivors):] {
			intent := takeFirstIntent(&q.intents, func(c *QueueIntent) bool {
				return c.Kind == kind && c.Text == text
			})
			if intent == nil {
				intent = takeFirstIntent(&q.intents, func(c *QueueIntent) bool {
					return c.Kind == kind
				})
			}
			clientID := ""
			if intent != nil {
				clientID = intent.ClientID
			}
			additions = append(additions, OwnedEntry{ClientID: clientID, Text: text})
		}
	}
	combined := append(survivors, additions...)
	if kind == QueueSteering {
		q.owners.Steering = combined
	} else {
		q.owners.FollowUp = combined
	}
}

// ClearIntents drops submissions that pi never queued.
func (q *QueueOwnership) ClearIntents() {
	q.mu.Lock()
	q.intents = nil
	q.mu.Unlock()
}

// HoldDrafts saves drafts for an offline client.
func (q *QueueOwnership) HoldDrafts(clientID string, texts QueueTexts) {
	if clientID == "" {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	previous := q.undeliveredDraft[clientID]
	if previous == nil {
		previous = &QueueTexts{}
	}
	previous.Steering = append(previous.Steering, texts.Steering...)
	previous.FollowUp = append(previous.FollowUp, texts.FollowUp...)
	q.undeliveredDraft[clientID] = previous
}

// DeliverDrafts hands held drafts to a client and forgets them on success.
func (q *QueueOwnership) DeliverDrafts(clientID string, deliver func(QueueTexts) bool) {
	q.mu.Lock()
	texts := q.undeliveredDraft[clientID]
	q.mu.Unlock()
	if texts == nil {
		return
	}
	if deliver(*texts) {
		q.mu.Lock()
		if cur, ok := q.undeliveredDraft[clientID]; ok && cur == texts {
			delete(q.undeliveredDraft, clientID)
		}
		q.mu.Unlock()
	}
}

// Snapshot copies the current owners.
func (q *QueueOwnership) Snapshot() QueueOwners {
	q.mu.Lock()
	defer q.mu.Unlock()
	return QueueOwners{
		Steering: append([]OwnedEntry(nil), q.owners.Steering...),
		FollowUp: append([]OwnedEntry(nil), q.owners.FollowUp...),
	}
}

// DrainedQueueEntry is one drained message; SubmissionID is set for attributed
// chat messages when available.
type DrainedQueueEntry struct {
	Text         string
	SubmissionID string
	ClientID     string
	HasClient    bool
}

// AttributeDrained groups drained queue entries by sender in queue order.
func AttributeDrained(owners QueueOwners, steering, followUp []DrainedQueueEntry, fallbackClientID string, findSubmission func(string) (OwnedEntry, bool)) map[string]*QueueTexts {
	groups := map[string]*QueueTexts{}
	add := func(clientID, kind, text string) {
		if clientID == "" {
			return
		}
		group := groups[clientID]
		if group == nil {
			group = &QueueTexts{}
			groups[clientID] = group
		}
		if kind == "steering" {
			group.Steering = append(group.Steering, text)
		} else {
			group.FollowUp = append(group.FollowUp, text)
		}
	}
	kinds := []struct {
		kind    QueueKind
		owners  []OwnedEntry
		drained []DrainedQueueEntry
	}{
		{QueueSteering, append([]OwnedEntry(nil), owners.Steering...), steering},
		{QueueFollowUp, append([]OwnedEntry(nil), owners.FollowUp...), followUp},
	}
	for _, source := range kinds {
		entries := append([]OwnedEntry(nil), source.owners...)
		for _, message := range source.drained {
			if message.Text == "" && message.SubmissionID == "" && !message.HasClient {
				continue
			}
			clientID := ""
			text := message.Text
			if message.HasClient {
				clientID = message.ClientID
			} else if message.SubmissionID != "" && findSubmission != nil {
				if entry, ok := findSubmission(message.SubmissionID); ok {
					clientID = entry.ClientID
					if entry.Text != "" {
						text = entry.Text
					}
				}
			} else {
				entry := takeFirstOwned(&entries, func(candidate OwnedEntry) bool {
					return candidate.Text == message.Text
				})
				if entry != nil {
					clientID = entry.ClientID
					if entry.Text != "" {
						text = entry.Text
					}
				} else {
					clientID = fallbackClientID
				}
			}
			add(clientID, string(source.kind), text)
		}
	}
	return groups
}

func queueTextsForClient(groups map[string]*QueueTexts, clientID string) QueueTexts {
	out := QueueTexts{Steering: []string{}, FollowUp: []string{}}
	if group := groups[clientID]; group != nil {
		out.Steering = append(out.Steering, group.Steering...)
		out.FollowUp = append(out.FollowUp, group.FollowUp...)
	}
	return out
}

func queueTextsEvent(sessionID string, texts QueueTexts) *protocol.QueuedDraftsRestoredEvent {
	steering := append([]string{}, texts.Steering...)
	followUp := append([]string{}, texts.FollowUp...)
	return &protocol.QueuedDraftsRestoredEvent{
		Type:      "queued_drafts_restored",
		SessionID: sessionID,
		Steering:  steering,
		FollowUp:  followUp,
	}
}

// SetOwners replaces the ownership ledger after a drain/dequeue operation.
func (q *QueueOwnership) SetOwners(steering, followUp []OwnedEntry) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.owners.Steering = append([]OwnedEntry(nil), steering...)
	q.owners.FollowUp = append([]OwnedEntry(nil), followUp...)
}
