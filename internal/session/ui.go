package session

import (
	"context"
	"errors"
	"strings"
	"time"

	"pimote/internal/jsonutil"
	"pimote/internal/protocol"
)

// PendingUI is one outstanding extension UI dialog awaiting a client answer.
type PendingUI struct {
	Event     *protocol.ExtensionUIRequestEvent
	RequestID string
	Method    string
	Resolve   func(value any, cancelled bool)
}

var dialogMethods = map[string]bool{
	"select":  true,
	"confirm": true,
	"input":   true,
	"editor":  true,
}

func (s *Slot) handleUIRequest(record map[string]any) {
	requestID := jsonutil.Str(record, "id")
	method := jsonutil.Str(record, "method")
	if requestID == "" || method == "" {
		return
	}
	var fields map[string]any
	eventMethod := method
	switch method {
	case "select":
		fields = map[string]any{
			"title":   record["title"],
			"options": record["options"],
		}
		if jsonutil.Bool(record, "allowCustomAnswer") {
			fields["allowCustomAnswer"] = true
		}
		if q, ok := record["question"]; ok && q != nil {
			fields["question"] = q
		}
	case "confirm":
		fields = map[string]any{"title": record["title"], "message": record["message"]}
	case "input":
		fields = map[string]any{"title": record["title"], "placeholder": record["placeholder"]}
	case "editor":
		fields = map[string]any{"title": record["title"], "prefill": record["prefill"]}
	case "notify":
		fields = map[string]any{"message": record["message"], "notifyType": record["notifyType"]}
		if fields["notifyType"] == nil {
			fields["notifyType"] = "info"
		}
	case "setStatus":
		fields = map[string]any{
			"key":  firstString(record, "statusKey", "key"),
			"text": firstString(record, "statusText", "text"),
		}
	case "setWidget":
		lines, hasLines := record["widgetLines"]
		if !hasLines {
			lines, hasLines = record["lines"]
		}
		placement, hasPlacement := record["widgetPlacement"]
		if !hasPlacement {
			placement, hasPlacement = record["placement"]
		}
		fields = map[string]any{
			"key": firstString(record, "widgetKey", "key"),
		}
		if hasLines {
			// Only string arrays are supported; clearing sends undefined/absent.
			switch v := lines.(type) {
			case []any:
				var out []string
				valid := true
				for _, item := range v {
					str, ok := item.(string)
					if !ok {
						valid = false
						break
					}
					out = append(out, str)
				}
				if valid {
					fields["lines"] = out
				}
			case []string:
				fields["lines"] = v
			case nil:
				fields["lines"] = nil
			}
		}
		if hasPlacement && placement != nil {
			fields["placement"] = placement
		} else {
			fields["placement"] = "aboveEditor"
		}
	case "setTitle":
		fields = map[string]any{"title": record["title"]}
	case "setEditorText", "set_editor_text":
		eventMethod = "setEditorText"
		fields = map[string]any{"text": record["text"]}
	default:
		// Unsupported UI methods are no-ops over the bridge.
		return
	}
	ev := &protocol.ExtensionUIRequestEvent{
		Type:      "extension_ui_request",
		SessionID: s.id,
		RequestID: requestID,
		Method:    eventMethod,
		Fields:    fields,
	}
	if allow, ok := fields["allowCustomAnswer"].(bool); ok && allow {
		ev.AllowCustomAnswer = true
	}
	if !dialogMethods[method] {
		s.sendAll(ev)
		return
	}
	answerCh := make(chan uiAnswer, 1)
	pending := &PendingUI{
		Event:     ev,
		RequestID: requestID,
		Method:    method,
		Resolve: func(value any, cancelled bool) {
			select {
			case answerCh <- uiAnswer{value: value, cancelled: cancelled}:
			default:
			}
		},
	}
	s.uiMu.Lock()
	s.pendingUI[requestID] = pending
	s.uiMu.Unlock()
	s.sendAll(ev)

	// Pi itself may auto-resolve dialogs with a timeout. Mirror that by
	// dismissing the client-visible dialog when the timeout elapses.
	timeoutMs := 0
	if v, ok := jsonutil.Number(record["timeout"]); ok && v > 0 {
		timeoutMs = int(v)
	}

	go func() {
		var answer uiAnswer
		if timeoutMs > 0 {
			timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
			defer timer.Stop()
			select {
			case answer = <-answerCh:
			case <-timer.C:
				s.uiMu.Lock()
				if cur, ok := s.pendingUI[requestID]; ok && cur == pending {
					delete(s.pendingUI, requestID)
				}
				s.uiMu.Unlock()
				s.sendAll(&protocol.ExtensionUIResolvedEvent{Type: "extension_ui_resolved", SessionID: s.id, RequestID: requestID})
				return
			}
		} else {
			answer = <-answerCh
		}
		client := s.Client()
		if client == nil {
			return
		}
		fields := map[string]any{}
		if answer.cancelled {
			fields["cancelled"] = true
		} else if pending.Method == "confirm" {
			if confirmed, ok := answer.value.(bool); ok {
				fields["confirmed"] = confirmed
			} else {
				fields["cancelled"] = true
			}
		} else if answer.value == nil {
			fields["cancelled"] = true
		} else if str, ok := answer.value.(string); ok {
			fields["value"] = str
		} else {
			fields["cancelled"] = true
		}
		_ = client.RespondUI(requestID, fields)
	}()
}

type uiAnswer struct {
	value     any
	cancelled bool
}

func firstString(record map[string]any, keys ...string) any {
	for _, key := range keys {
		if v, ok := record[key]; ok {
			return v
		}
	}
	return nil
}

func (s *Slot) dismissUI(requestID string, value any, cancelled bool, exceptClientID string) {
	s.uiMu.Lock()
	pending, ok := s.pendingUI[requestID]
	if ok {
		delete(s.pendingUI, requestID)
	}
	s.uiMu.Unlock()
	if !ok {
		return
	}
	pending.Resolve(value, cancelled)
	ev := &protocol.ExtensionUIResolvedEvent{Type: "extension_ui_resolved", SessionID: s.id, RequestID: requestID}
	s.observersMu.RLock()
	observers := make([]*Observer, 0, len(s.observers))
	for _, o := range s.observers {
		if exceptClientID != "" && o.ClientID == exceptClientID {
			continue
		}
		observers = append(observers, o)
	}
	s.observersMu.RUnlock()
	for _, o := range observers {
		o.Send(ev)
	}
}

// RespondToUI answers a pending extension dialog from a client.
func (s *Slot) RespondToUI(clientID string, command map[string]any, attached bool, username string) error {
	requestID := jsonutil.Str(command, "requestId")
	if requestID == "" {
		return errors.New("Invalid dialog response")
	}
	s.uiMu.Lock()
	pending, ok := s.pendingUI[requestID]
	s.uiMu.Unlock()
	if !ok {
		return nil
	}
	if !attached {
		return errors.New("Open the session before responding to this question")
	}
	cancelled := jsonutil.Bool(command, "cancelled")
	isConfirm := pending.Method == "confirm"
	if cancelled {
		var value any
		if isConfirm {
			value = false
		}
		s.dismissUI(requestID, value, true, clientID)
		_ = username
		return nil
	}
	if isConfirm {
		if command["confirmed"] == nil {
			if _, ok := command["confirmed"].(bool); !ok {
				return errors.New("Invalid dialog response")
			}
		}
		confirmed := jsonutil.Bool(command, "confirmed")
		s.dismissUI(requestID, confirmed, false, clientID)
		return nil
	}
	value, ok := command["value"].(string)
	if !ok {
		return errors.New("Invalid dialog response")
	}
	s.dismissUI(requestID, value, false, clientID)
	return nil
}

func (s *Slot) resolveAllPendingUI(exceptReason any) {
	_ = exceptReason
	s.uiMu.Lock()
	ids := make([]string, 0, len(s.pendingUI))
	for id := range s.pendingUI {
		ids = append(ids, id)
	}
	pending := s.pendingUI
	s.pendingUI = make(map[string]*PendingUI)
	s.uiMu.Unlock()
	for _, id := range ids {
		pending[id].Resolve(nil, true)
		s.sendAll(&protocol.ExtensionUIResolvedEvent{Type: "extension_ui_resolved", SessionID: s.id, RequestID: id})
	}
}

// ReplayPendingUI resends outstanding dialogs to a newly attached observer.
func (s *Slot) ReplayPendingUI(obs *Observer) {
	if obs == nil {
		return
	}
	s.uiMu.Lock()
	events := make([]*protocol.ExtensionUIRequestEvent, 0, len(s.pendingUI))
	for _, p := range s.pendingUI {
		events = append(events, p.Event)
	}
	s.uiMu.Unlock()
	for _, ev := range events {
		obs.SendRaw(ev)
	}
}

// BroadcastExtensionNotification sends a synthetic fire-and-forget UI request.
func (s *Slot) BroadcastExtensionNotification(method string, fields map[string]any) {
	id := "pimote-" + strings.ReplaceAll(NewSessionID(), "-", "")
	ev := &protocol.ExtensionUIRequestEvent{
		Type: "extension_ui_request", SessionID: s.id, RequestID: id,
		Method: method, Fields: fields,
	}
	s.sendAll(ev)
}

// UIResponder sends extension UI responses back to pi.
func (s *Slot) respondUIFields(requestID string, fields map[string]any) {
	client := s.Client()
	if client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = ctx
	_ = client.RespondUI(requestID, fields)
}
