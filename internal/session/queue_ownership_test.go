package session

import (
	"reflect"
	"testing"
)

func TestQueueOwnershipSyncMatchesIntentsAndOccurrences(t *testing.T) {
	o := NewQueueOwnership()
	o.Intend(QueueSteering, "alice", "one")
	o.SyncFromPi(QueueSteering, []string{"one"})
	o.Intend(QueueFollowUp, "bob", "expanded elsewhere")
	o.SyncFromPi(QueueFollowUp, []string{"expanded text"})

	owners := o.Snapshot()
	if len(owners.Steering) != 1 || owners.Steering[0] != (OwnedEntry{ClientID: "alice", Text: "one"}) {
		t.Fatalf("steering owners = %#v", owners.Steering)
	}
	if len(owners.FollowUp) != 1 || owners.FollowUp[0] != (OwnedEntry{ClientID: "bob", Text: "expanded text"}) {
		t.Fatalf("followUp owners = %#v", owners.FollowUp)
	}

	// A queued message with no intent stays unowned.
	o.SyncFromPi(QueueSteering, []string{"one", "raw"})
	owners = o.Snapshot()
	if len(owners.Steering) != 2 || owners.Steering[1] != (OwnedEntry{Text: "raw"}) {
		t.Fatalf("unowned steering entry = %#v", owners.Steering)
	}
}

func TestQueueOwnershipSyncOccurrenceRemoval(t *testing.T) {
	build := func() *QueueOwnership {
		o := NewQueueOwnership()
		o.Intend(QueueSteering, "a", "one")
		o.SyncFromPi(QueueSteering, []string{"one"})
		o.Intend(QueueSteering, "b", "two")
		o.SyncFromPi(QueueSteering, []string{"one", "two"})
		o.Intend(QueueSteering, "c", "one")
		o.SyncFromPi(QueueSteering, []string{"one", "two", "one"})
		return o
	}

	// Delivery removes the earliest occurrence of "one" (non-discard).
	o := build()
	o.SyncFromPi(QueueSteering, []string{"two", "one"})
	want := []OwnedEntry{{ClientID: "b", Text: "two"}, {ClientID: "c", Text: "one"}}
	if got := o.Snapshot().Steering; !reflect.DeepEqual(got, want) {
		t.Fatalf("non-discard survivors = %#v, want %#v", got, want)
	}

	// Explicit removal preserves owner order and keeps the earliest occurrence.
	o = build()
	o.BeginDiscard()
	o.SyncFromPi(QueueSteering, []string{"one", "two"})
	o.EndDiscard()
	want = []OwnedEntry{{ClientID: "a", Text: "one"}, {ClientID: "b", Text: "two"}}
	if got := o.Snapshot().Steering; !reflect.DeepEqual(got, want) {
		t.Fatalf("discard survivors = %#v, want %#v", got, want)
	}
}

func TestQueueOwnershipCancelAndClearIntents(t *testing.T) {
	o := NewQueueOwnership()
	cancelled := o.Intend(QueueSteering, "alice", "never queued")
	o.Cancel(cancelled)
	o.SyncFromPi(QueueSteering, []string{"never queued"})
	if got := o.Snapshot().Steering; len(got) != 1 || got[0].ClientID != "" {
		t.Fatalf("cancelled intent still attributed: %#v", got)
	}

	o.Intend(QueueFollowUp, "bob", "consumed")
	o.ClearIntents()
	o.SyncFromPi(QueueFollowUp, []string{"consumed"})
	if got := o.Snapshot().FollowUp; len(got) != 1 || got[0].ClientID != "" {
		t.Fatalf("cleared intent still attributed: %#v", got)
	}
}

func TestQueueOwnershipDraftsHoldAndDeliver(t *testing.T) {
	o := NewQueueOwnership()
	o.HoldDrafts("alice", QueueTexts{Steering: []string{"one"}, FollowUp: []string{"two"}})
	o.HoldDrafts("alice", QueueTexts{Steering: []string{"three"}})

	want := QueueTexts{Steering: []string{"one", "three"}, FollowUp: []string{"two"}}
	var delivered []QueueTexts
	o.DeliverDrafts("alice", func(texts QueueTexts) bool {
		delivered = append(delivered, texts)
		return false
	})
	o.DeliverDrafts("alice", func(texts QueueTexts) bool {
		delivered = append(delivered, texts)
		return true
	})
	if len(delivered) != 2 || !reflect.DeepEqual(delivered[0], want) || !reflect.DeepEqual(delivered[1], want) {
		t.Fatalf("delivered = %#v", delivered)
	}
	// Deleted after successful delivery.
	o.DeliverDrafts("alice", func(QueueTexts) bool {
		t.Fatal("drafts delivered twice")
		return true
	})
}

func TestAttributeDrainedGroupsByOwnerAndFallback(t *testing.T) {
	owners := QueueOwners{
		Steering: []OwnedEntry{{ClientID: "a", Text: "first"}},
		FollowUp: []OwnedEntry{{ClientID: "b", Text: "second"}},
	}
	groups := AttributeDrained(owners,
		[]DrainedQueueEntry{{Text: "first", SubmissionID: "sub-1"}},
		[]DrainedQueueEntry{{Text: "expanded"}, {Text: "second"}},
		"fallback",
		func(id string) (OwnedEntry, bool) {
			if id == "sub-1" {
				return OwnedEntry{ClientID: "chat-owner", Text: "first"}, true
			}
			return OwnedEntry{}, false
		},
	)
	if got := groups["chat-owner"]; got == nil || !reflect.DeepEqual(got.Steering, []string{"first"}) {
		t.Fatalf("submission owner group = %#v", groups["chat-owner"])
	}
	if got := groups["fallback"]; got == nil || !reflect.DeepEqual(got.FollowUp, []string{"expanded"}) {
		t.Fatalf("fallback group = %#v", groups["fallback"])
	}
	// The owner for "second" was matched by text after fallback consumed "expanded".
	if got := groups["b"]; got == nil || !reflect.DeepEqual(got.FollowUp, []string{"second"}) {
		t.Fatalf("legacy owner group = %#v", groups["b"])
	}
}
