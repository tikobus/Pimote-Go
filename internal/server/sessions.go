package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"pimote/internal/jsonutil"
	"pimote/internal/pi"
	"pimote/internal/protocol"
	"pimote/internal/session"
	"pimote/internal/store"
)

func (s *Server) attachBaseline(slot *session.Slot, obs *session.Observer) {
	if obs == nil || !obs.Attached {
		return
	}
	snap := slot.Snapshot()
	snap.Reason = "reset"
	session.SendFullResync(snap, obs.SendRaw, nil)
	s.sendPanelDownloadBaseline(obs, slot.SessionID())
}

func (s *Server) sendPanelDownloadBaseline(obs *session.Observer, sessionID string) {
	if obs == nil || obs.SendRaw == nil {
		return
	}
	obs.SendRaw(s.panelUpdateEvent(sessionID))
	obs.SendRaw(s.downloadSnapshotEvent(sessionID, "restored"))
}

func (s *Server) broadcastSessionOpened(sessionID, workspacePath, audienceUser, excludeClientID string) {
	ws := s.workspaceInfo(workspacePath)
	if ws == nil {
		return
	}
	ev := &protocol.SessionOpenedEvent{Type: "session_opened", SessionID: sessionID, Workspace: *ws}
	for _, other := range s.snapshotClients() {
		if audienceUser != "" && (other.user != audienceUser || other.id == excludeClientID) {
			continue
		}
		other.Send(ev)
	}
}

func (s *Server) handleOpenSession(c *Client, id string, cmd map[string]any) error {
	sessionID := strField(cmd, "sessionId")
	workspacePath := strField(cmd, "workspacePath")
	attachment, err := validateOpenSessionTranscript(cmd)
	if err != nil {
		return err
	}

	var after *int64
	if raw, ok := cmd["lastCursor"]; ok {
		if n, ok := toInt64(raw); ok {
			after = &n
		}
	}
	replayID := strField(cmd, "lastReplayId")

	if sessionID == "" {
		if workspacePath == "" {
			c.sendResponse(id, false, nil, "workspace_required")
			return nil
		}
		res, err := s.manager.OpenSession(context.Background(), workspacePath, session.OpenOptions{})
		if err != nil {
			return err
		}
		s.broadcastSessionOpened(res.Slot.SessionID(), res.Slot.WorkspacePath(), c.user, c.id)
		slot := res.Slot
		var mode string
		var newObs *session.Observer
		if attachment != nil {
			obs, attachMode, err := slot.AttachObserver(c.id, c.user, c.sendRawEvent, nil, "", attachment, "transcript_sync")
			if err != nil {
				return err
			}
			newObs = obs
			mode = attachMode
			s.markAttached(c, slot.SessionID())
		} else {
			newObs = slot.AttachSimple(c.id, c.user, c.sendRawEvent, false)
			s.markAttached(c, slot.SessionID())
		}
		resp := map[string]any{
			"sessionId":     slot.SessionID(),
			"workspacePath": slot.WorkspacePath(),
			"workspace":     s.workspaceInfo(slot.WorkspacePath()),
			"meta":          slot.Meta(),
			"commands":      slot.Commands(),
		}
		if mode != "" {
			resp["restoreMode"] = mode
		}
		if attachment == nil {
			resp["initialSnapshot"] = slot.Snapshot()
		}
		c.sendResponse(id, true, resp, "")
		s.sendPanelDownloadBaseline(newObs, slot.SessionID())
		return nil
	}

	// Existing session (live or reopen from disk).
	var restoreMode string
	var slot *session.Slot
	var attachedObs *session.Observer
	err = s.manager.WithOperation(context.Background(), sessionID, func() error {
		existing := s.manager.ByID(sessionID)
		reopened := false
		if existing != nil {
			if sf := existing.SessionFile(); sf != "" && s.store.IsArchived(sf) {
				restoreMode = "__archived__"
				return nil
			}
			slot = existing
			obs, mode, err := slot.AttachObserver(c.id, c.user, c.sendRawEvent, after, replayID, attachment, "full_resync_no_cursor")
			if err != nil {
				return err
			}
			attachedObs = obs
			restoreMode = mode
			s.markAttached(c, sessionID)
			return nil
		}
		rec := s.store.FindRecord(sessionID, workspacePath)
		if rec == nil {
			restoreMode = "__not_found__"
			return nil
		}
		if s.store.IsArchived(rec.Path) {
			restoreMode = "__archived__"
			return nil
		}
		ws := rec.CWD
		if ws == "" {
			ws = workspacePath
		}
		res, err := s.manager.OpenSession(context.Background(), ws, session.OpenOptions{SessionFile: rec.Path, SessionID: sessionID})
		if err != nil {
			return err
		}
		slot = res.Slot
		reopened = true
		_ = reopened
		obs, mode, err := slot.AttachObserver(c.id, c.user, c.sendRawEvent, after, replayID, attachment, "disk_full_resync")
		if err != nil {
			return err
		}
		attachedObs = obs
		restoreMode = mode
		s.markAttached(c, sessionID)
		return nil
	})
	if err != nil {
		return err
	}
	if restoreMode == "__archived__" {
		c.sendResponse(id, false, nil, "session_archived")
		return nil
	}
	if restoreMode == "__not_found__" {
		c.sendResponse(id, false, nil, "session_not_found")
		return nil
	}
	if slot == nil {
		c.sendResponse(id, false, nil, "session_not_found")
		return nil
	}
	c.sendResponse(id, true, map[string]any{
		"sessionId":     slot.SessionID(),
		"workspacePath": slot.WorkspacePath(),
		"restoreMode":   restoreMode,
		"workspace":     s.workspaceInfo(slot.WorkspacePath()),
		"meta":          slot.Meta(),
		"commands":      slot.Commands(),
	}, "")
	s.sendPanelDownloadBaseline(attachedObs, slot.SessionID())
	return nil
}

func (s *Server) handleViewSession(c *Client, id string, cmd map[string]any) error {
	sessionID := strField(cmd, "sessionId")
	if slot := s.manager.ByID(sessionID); slot != nil {
		c.sendRawEvent(s.panelUpdateEvent(sessionID))
		c.sendRawEvent(s.downloadSnapshotEvent(sessionID, "restored"))
	}
	c.sendResponse(id, true, nil, "")
	return nil
}

func (s *Server) markAttached(c *Client, sessionID string) {
	c.mu.Lock()
	if c.sessions == nil {
		c.sessions = map[string]bool{}
	}
	c.sessions[sessionID] = true
	c.mu.Unlock()
}

func (s *Server) handleSessionCommand(c *Client, id, typ string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	if sid == "" {
		c.sendResponse(id, false, nil, "sessionId is required")
		return nil
	}
	slot := s.manager.ByID(sid)
	if slot == nil {
		return errors.New("Session not found: " + sid)
	}
	if c.user == "" {
		c.user = "default"
	}
	if isChatCommand(typ) && slot.Observer(c.id) == nil {
		return errors.New("Open the session before using its chat")
	}

	// Pimote-owned slash commands.
	directSlash := typ == "prompt" || typ == "steer" || typ == "follow_up"
	submitSlash := typ == "submit_chat_message" && strField(cmd, "delivery") != "nextTurn"
	if directSlash || submitSlash {
		msg := strField(cmd, "message")
		trimmed := strings.TrimSpace(msg)
		if strings.HasPrefix(trimmed, "/") {
			fields := strings.Fields(trimmed)
			slash := strings.TrimPrefix(fields[0], "/")
			if slash == "new" {
				oldID := slot.SessionID()
				res, err := s.manager.OpenSession(context.Background(), slot.WorkspacePath(), session.OpenOptions{})
				if err != nil {
					return err
				}
				newSlot := res.Slot
				newObs := newSlot.AttachSimple(c.id, c.user, c.sendRawEvent, false)
				s.markAttached(c, newSlot.SessionID())
				if old := s.manager.ByID(oldID); old != nil {
					old.DetachObserver(c.id)
				}
				s.broadcastSessionOpened(newSlot.SessionID(), newSlot.WorkspacePath(), c.user, c.id)
				c.sendResponse(id, true, map[string]any{"sessionId": newSlot.SessionID(), "workspacePath": newSlot.WorkspacePath()}, "")
				s.sendPanelDownloadBaseline(newObs, newSlot.SessionID())
				return nil
			}
			if slash == "reload" && trimmed == "/reload" {
				if slot.State().IsStreaming || slot.State().IsCompacting {
					c.sendResponse(id, true, nil, "")
					return nil
				}
				s.reloadSlot(c, slot)
				c.sendResponse(id, true, nil, "")
				return nil
			}
			if slash == "tree" && directSlash && typ == "prompt" {
				data, err := s.treeData(slot)
				if err != nil {
					return err
				}
				c.sendResponse(id, true, data, "")
				return nil
			}
			if slash == "compact" && directSlash && typ == "prompt" {
				instructions := strings.TrimSpace(trimmed[len("/compact"):])
				client := slot.Client()
				if client == nil {
					return errors.New("session is not running")
				}
				res, err := client.Compact(context.Background(), instructions)
				if err != nil {
					return err
				}
				c.sendResponse(id, true, map[string]any{"result": res}, "")
				return nil
			}
		}
	}

	switch typ {
	case "new_session":
		cancelled, err := slot.ResetSession(context.Background())
		if err != nil {
			return err
		}
		c.sendResponse(id, true, map[string]any{"success": !cancelled}, "")
		return nil
	case "set_session_name":
		name := strField(cmd, "name")
		if err := slot.SetSessionName(context.Background(), name); err != nil {
			return err
		}
		c.sendResponse(id, true, nil, "")
		return nil
	case "fork":
		return s.handleFork(c, id, slot, cmd)
	case "get_transcript_window", "get_entry_content":
		return s.handleTranscriptCommand(c, id, slot, typ, cmd)
	case "prompt":
		return s.handlePrompt(c, id, slot, cmd, "prompt")
	case "steer":
		return s.handlePrompt(c, id, slot, cmd, "steer")
	case "follow_up":
		return s.handlePrompt(c, id, slot, cmd, "follow_up")
	case "submit_chat_message":
		return s.handleSubmitChatMessage(c, id, slot, cmd)
	case "recall_chat_message", "set_chat_hold", "set_chat_typing", "run_chat_now":
		return s.handleChatControl(c, id, slot, typ, cmd)
	case "dequeue_steering":
		if client := slot.Client(); client == nil {
			return errors.New("session is not running")
		}
		if raw, exists := cmd["message"]; exists {
			msg, _ := raw.(string)
			removed := slot.DequeueSteeringMessage(msg)
			c.sendResponse(id, true, map[string]any{"steering": removed.Steering, "followUp": removed.FollowUp}, "")
			return nil
		}
		drafts, err := slot.DrainQueues(c.id, false)
		if err != nil {
			return err
		}
		c.sendResponse(id, true, map[string]any{"steering": drafts.Steering, "followUp": drafts.FollowUp}, "")
		return nil
	case "abort":
		if client := slot.Client(); client == nil {
			return errors.New("session is not running")
		}
		drafts, abortErr := slot.AbortWithDrafts(c.id, 30)
		data := map[string]any{"steering": drafts.Steering, "followUp": drafts.FollowUp}
		if abortErr != nil {
			return &responseDataError{message: abortErr.Error(), data: data}
		}
		c.sendResponse(id, true, data, "")
		return nil
	case "bash":
		return s.handleBash(c, id, slot, cmd)
	case "abort_bash":
		s.cancelBash(slot.SessionID())
		if client := slot.Client(); client != nil {
			_ = client.AbortBash(context.Background())
		}
		c.sendResponse(id, true, nil, "")
		return nil
	case "set_model":
		client := slot.Client()
		if client == nil {
			return errors.New("session is not running")
		}
		provider := strField(cmd, "provider")
		modelID := strField(cmd, "modelId")
		models, err := slot.AvailableModels(context.Background())
		if err != nil {
			return err
		}
		found := false
		for _, m := range models {
			if m.Provider == provider && m.ID == modelID {
				found = true
				break
			}
		}
		if !found {
			return errors.New("Model not found: " + provider + "/" + modelID)
		}
		if _, err := client.SetModel(context.Background(), provider, modelID); err != nil {
			return err
		}
		_ = slot.RefreshState(context.Background())
		st := slot.State()
		c.sendResponse(id, true, map[string]any{
			"model": st.Model, "thinkingLevel": st.ThinkingLevel,
			"availableThinkingLevels": st.AvailableThinkingLevels,
		}, "")
		return nil
	case "cycle_model":
		client := slot.Client()
		if client == nil {
			return errors.New("session is not running")
		}
		res, err := client.CycleModel(context.Background())
		if err != nil {
			return err
		}
		if res == nil || res.Model == nil {
			c.sendResponse(id, true, nil, "")
			return nil
		}
		_ = slot.RefreshState(context.Background())
		c.sendResponse(id, true, map[string]any{
			"model": mapModelRef(res.Model), "thinkingLevel": res.ThinkingLevel, "isScoped": res.IsScoped,
		}, "")
		return nil
	case "get_available_models":
		models, err := slot.AvailableModels(context.Background())
		if err != nil {
			return err
		}
		out := make([]protocol.ModelRef, 0, len(models))
		for i := range models {
			out = append(out, mapModelRef(&models[i]))
		}
		c.sendResponse(id, true, map[string]any{"models": out}, "")
		return nil
	case "set_thinking_level":
		level := strField(cmd, "level")
		valid := map[string]bool{"off": true, "minimal": true, "low": true, "medium": true, "high": true, "xhigh": true, "max": true}
		if !valid[level] {
			return errors.New("Invalid thinking level: " + level)
		}
		client := slot.Client()
		if client == nil {
			return errors.New("session is not running")
		}
		if err := client.SetThinkingLevel(context.Background(), level); err != nil {
			return err
		}
		_ = slot.RefreshState(context.Background())
		c.sendResponse(id, true, map[string]any{"level": slot.State().ThinkingLevel}, "")
		return nil
	case "cycle_thinking_level":
		client := slot.Client()
		if client == nil {
			return errors.New("session is not running")
		}
		res, err := client.CycleThinkingLevel(context.Background())
		if err != nil {
			return err
		}
		_ = slot.RefreshState(context.Background())
		c.sendResponse(id, true, map[string]any{"level": res.Level}, "")
		return nil
	case "get_available_thinking_levels":
		st := slot.State()
		c.sendResponse(id, true, map[string]any{"levels": st.AvailableThinkingLevels}, "")
		return nil
	case "compact":
		client := slot.Client()
		if client == nil {
			return errors.New("session is not running")
		}
		res, err := client.Compact(context.Background(), strField(cmd, "customInstructions"))
		if err != nil {
			return err
		}
		c.sendResponse(id, true, map[string]any{"result": res}, "")
		return nil
	case "set_auto_compaction":
		client := slot.Client()
		if client == nil {
			return errors.New("session is not running")
		}
		enabled := boolField(cmd, "enabled")
		if err := client.SetAutoCompaction(context.Background(), enabled); err != nil {
			return err
		}
		_ = slot.RefreshState(context.Background())
		c.sendResponse(id, true, map[string]any{"enabled": slot.State().AutoCompactionEnabled}, "")
		return nil
	case "get_state":
		c.sendResponse(id, true, map[string]any{"state": slot.State()}, "")
		return nil
	case "get_messages":
		c.sendResponse(id, true, map[string]any{"messages": slot.ReadMessages()}, "")
		return nil
	case "get_session_stats":
		if err := slot.RefreshStats(context.Background()); err != nil {
			return err
		}
		c.sendResponse(id, true, map[string]any{"stats": slot.Stats()}, "")
		return nil
	case "get_session_meta":
		_ = slot.RefreshStats(context.Background())
		c.sendResponse(id, true, map[string]any{"meta": slot.Meta()}, "")
		return nil
	case "get_commands":
		cmds := slot.Commands()
		if cmds == nil {
			cmds = []protocol.CommandInfo{}
		}
		c.sendResponse(id, true, map[string]any{"commands": cmds}, "")
		return nil
	case "complete_args":
		c.sendResponse(id, true, map[string]any{"items": []protocol.AutocompleteItem{}}, "")
		return nil
	case "complete_file_refs":
		prefix := strField(cmd, "prefix")
		items, fdAvailable := runFdFileRefs(slot.WorkspacePath(), prefix)
		c.mu.Lock()
		warn := !fdAvailable && !c.fdWarned
		if warn {
			c.fdWarned = true
		}
		c.mu.Unlock()
		if warn {
			_ = c.sendRawEvent(&protocol.ExtensionUIRequestEvent{
				Type:      "extension_ui_request",
				SessionID: slot.SessionID(),
				RequestID: fmt.Sprintf("fd-missing-%d", time.Now().UnixMilli()),
				Method:    "notify",
				Fields: map[string]any{
					"message":    "fd not found — file autocomplete is unavailable. Install fd to enable it.",
					"notifyType": "warning",
				},
			})
		}
		c.sendResponse(id, true, map[string]any{"items": items}, "")
		return nil
	case "get_tree":
		data, err := s.treeData(slot)
		if err != nil {
			return err
		}
		c.sendResponse(id, true, data, "")
		return nil
	case "navigate_tree":
		return s.handleNavigateTree(c, id, slot, cmd)
	case "set_tree_label":
		return s.handleSetTreeLabel(c, id, slot, cmd)
	case "get_session_browsers":
		return errors.New("Open the session before viewing its browsers")
	case "get_recap_anchor", "request_recap", "mark_caught_up":
		return errors.New("Recap is unavailable")
	case "get_context_preview", "compare_change_history":
		return errors.New("Invalid or unavailable change history request")
	}
	return errors.New("Unsupported session surface command: " + typ)
}

func mapModelRef(m *pi.Model) protocol.ModelRef {
	if m == nil {
		return protocol.ModelRef{}
	}
	name := m.Name
	if name == "" {
		name = m.ID
	}
	return protocol.ModelRef{Provider: m.Provider, ID: m.ID, Name: name}
}

func commandToken(message string) string {
	token := strings.Fields(strings.TrimSpace(message))
	if len(token) == 0 {
		return ""
	}
	first := token[0]
	if !strings.HasPrefix(first, "/") {
		return ""
	}
	return strings.ToLower(strings.TrimPrefix(first, "/"))
}

func trimLeadingSpace(s string) string {
	return strings.TrimLeftFunc(s, func(r rune) bool {
		switch r {
		case ' ', '\t', '\n', '\r', '\v', '\f':
			return true
		}
		return false
	})
}

func (s *Server) promptInputBytes(c *Client, message string, rawImages []string, cmid string) int64 {
	contentBytes := len(message)
	for _, img := range rawImages {
		contentBytes += len(img)
	}
	contentBytes += len(cmid)
	c.mu.Lock()
	wireBytes := int64(c.lastFrameBytes)
	c.mu.Unlock()
	bytes := wireBytes
	if int64(contentBytes) > bytes {
		bytes = int64(contentBytes)
	}
	return bytes
}

func (s *Server) handlePrompt(c *Client, id string, slot *session.Slot, cmd map[string]any, op string) error {
	client := slot.Client()
	if client == nil {
		return errors.New("session is not running")
	}
	message := strField(cmd, "message")
	rawImages := strSlice(cmd["images"])
	cmid := strField(cmd, "clientMessageId")
	promptBytes := s.promptInputBytes(c, message, rawImages, cmid)
	if promptBytes > maxPromptFrameBytes {
		return errors.New("Prompt command is too large")
	}
	resolved, err := s.images.ResolveInputs(rawImages, protocol.MaxPromptImageBase64Length)
	if err != nil {
		return err
	}
	images := make([]pi.Image, 0, len(resolved))
	for _, img := range resolved {
		images = append(images, pi.Image{Type: img.Type, Data: img.Data, MimeType: img.MimeType})
	}
	behavior := "steer"
	switch op {
	case "steer":
		behavior = "steer"
	case "follow_up":
		behavior = "followUp"
	default:
		if strField(cmd, "streamingBehavior") == "blocking" {
			behavior = "followUp"
		}
	}
	trimmed := strings.TrimSpace(message)
	slash := commandToken(message)
	if slash == "tree" {
		data, err := s.treeData(slot)
		if err != nil {
			return err
		}
		c.sendResponse(id, true, data, "")
		return nil
	}
	if slash == "compact" {
		instructions := strings.TrimSpace(trimmed[len("/compact"):])
		res, err := client.Compact(context.Background(), instructions)
		if err != nil {
			return err
		}
		c.sendResponse(id, true, map[string]any{"result": res}, "")
		return nil
	}
	if slash != "" {
		// Extension / slash commands can wait on dialogs; reserve admission and
		// dispatch asynchronously so later prompts are not blocked behind them.
		release, err := slot.ReservePromptAdmission(promptBytes)
		if err != nil {
			return err
		}
		go func() {
			defer release()
			_, _ = client.Prompt(context.Background(), message, images, behavior)
		}()
		c.sendResponse(id, true, nil, "")
		return nil
	}
	sender := c.user
	if sender == "" {
		sender = "default"
	}
	var contextPosts []*session.ChatPostEntry
	registered := false
	expectEcho := false
	var intent *session.QueueIntent
	var res pi.PromptResult
	err = slot.RunPromptAdmission(promptBytes, func() error {
		promptMessage := message
		promptImages := append([]pi.Image(nil), images...)
		wasStreaming := slot.State().IsStreaming
		if chat := slot.Chat(); chat != nil && slash == "" {
			contextPosts = chat.ContextForDirectPrompt()
			if len(contextPosts) > 0 {
				parts := make([]string, 0, len(contextPosts)+1)
				parts = append(parts, message)
				for _, post := range contextPosts {
					parts = append(parts, post.Message)
					for _, im := range post.Images {
						promptImages = append(promptImages, pi.Image{
							Type:     jsonutil.Str(im, "type"),
							Data:     jsonutil.Str(im, "data"),
							MimeType: jsonutil.Str(im, "mimeType"),
						})
					}
				}
				promptMessage = strings.Join(parts, session.ChatPromptSeparator)
			}
			chat.RegisterStartingPosts(contextPosts, sender, false)
			registered = true
		}
		expectEcho = cmid != "" && slash == "" && !wasStreaming
		if expectEcho {
			slot.ExpectPromptEcho(cmid)
		}
		intent = slot.IntendQueue(behavior, c.id, message)
		r, err := client.Prompt(context.Background(), promptMessage, promptImages, behavior)
		if err != nil {
			return err
		}
		res = r
		return nil
	})
	outcome := res.Disposition
	if outcome == "" {
		outcome = "queued"
	}
	if err != nil || outcome != "queued" {
		slot.CancelQueueIntent(intent)
	}
	if err != nil || outcome != "started" {
		if registered {
			if chat := slot.Chat(); chat != nil {
				chat.RollbackStartingPosts(contextPosts)
			}
		}
		if expectEcho {
			slot.ExpectPromptEcho("")
		}
	}
	if err != nil {
		return err
	}
	c.sendResponse(id, true, map[string]any{"outcome": outcome}, "")
	return nil
}

func (s *Server) handleSubmitChatMessage(c *Client, id string, slot *session.Slot, cmd map[string]any) error {
	client := slot.Client()
	if client == nil {
		return errors.New("session is not running")
	}
	message := strField(cmd, "message")
	rawImages := strSlice(cmd["images"])
	cmid := strField(cmd, "clientMessageId")
	contentBytes := len(message)
	for _, img := range rawImages {
		contentBytes += len(img)
	}
	promptBytes := s.promptInputBytes(c, message, rawImages, cmid)
	if promptBytes > maxPromptFrameBytes {
		return errors.New("Prompt command is too large")
	}
	if len(message) > maxChatTextBytes || contentBytes > maxChatContentBytes || len(rawImages) > maxChatImages || utf16Len(cmid) > 256 {
		return errors.New("Chat message is too large")
	}
	if strings.TrimSpace(message) == "" && len(rawImages) == 0 {
		return errors.New("Chat message is empty")
	}
	delivery := strField(cmd, "delivery")
	text := trimLeadingSpace(message)
	slash := commandToken(text)
	extension := slash != "" && slot.IsExtensionCommand(slash)
	if delivery != "nextTurn" && (slash == "tree" || slash == "compact" || extension) {
		forward := make(map[string]any, len(cmd))
		for k, v := range cmd {
			forward[k] = v
		}
		if slash != "" {
			forward["message"] = text
		}
		op := "prompt"
		if delivery == "steer" {
			op = "steer"
		} else if delivery == "followUp" {
			op = "follow_up"
		}
		if extension {
			// Extension commands must go through the prompt RPC (steer/follow-up
			// reject slash input), carrying delivery as pi's streamingBehavior.
			op = "prompt"
			if delivery == "followUp" {
				forward["streamingBehavior"] = "blocking"
			} else {
				forward["streamingBehavior"] = "streaming"
			}
		}
		return s.handlePrompt(c, id, slot, forward, op)
	}
	chat := slot.Chat()
	if chat == nil {
		if delivery == "nextTurn" {
			return errors.New("Posting for the next run requires a root chat")
		}
		forward := make(map[string]any, len(cmd))
		for k, v := range cmd {
			forward[k] = v
		}
		forward["message"] = text
		op := "prompt"
		if delivery == "steer" {
			op = "steer"
		} else if delivery == "followUp" {
			op = "follow_up"
		}
		return s.handlePrompt(c, id, slot, forward, op)
	}
	username := c.user
	if username == "" {
		return errors.New("Session chat requires a named caller")
	}
	_ = chat.SetTyping(username, false)
	if err := slot.RunPromptAdmission(promptBytes, func() error {
		if slot.Observer(c.id) == nil {
			return errors.New("Open the session before using its chat")
		}
		_, err := chat.Submit(protocol.SubmitChatMessageCommand{
			Type:                      "submit_chat_message",
			SessionID:                 strField(cmd, "sessionId"),
			Message:                   message,
			Delivery:                  protocol.ChatDelivery(delivery),
			Images:                    rawImages,
			ClientMessageID:           cmid,
			ArchiveAfterReplyRevision: strField(cmd, "archiveAfterReplyRevision"),
		}, username, c.id, nil)
		return err
	}); err != nil {
		return err
	}
	c.sendResponse(id, true, nil, "")
	return nil
}

func (s *Server) handleChatControl(c *Client, id string, slot *session.Slot, typ string, cmd map[string]any) error {
	username := c.user
	chat := slot.Chat()
	if chat == nil || username == "" {
		return errors.New("Session chat requires a root surface and a named caller")
	}
	if slot.Observer(c.id) == nil {
		return errors.New("Open the session before using its chat")
	}
	var err error
	switch typ {
	case "recall_chat_message":
		err = chat.Recall(strField(cmd, "submissionId"), username)
	case "set_chat_hold":
		err = chat.Hold(boolField(cmd, "held"), username)
	case "set_chat_typing":
		err = chat.SetTyping(username, boolField(cmd, "typing"))
	case "run_chat_now":
		err = chat.RequestRunNow(nil)
	default:
		return errors.New("Unsupported session surface command: " + typ)
	}
	if err != nil {
		return err
	}
	c.sendResponse(id, true, nil, "")
	return nil
}

func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
	}
	return n
}

func (s *Server) handleFork(c *Client, id string, slot *session.Slot, cmd map[string]any) error {
	entryID := strField(cmd, "entryId")
	if entryID == "" {
		return errors.New("entryId is required")
	}
	workspacePath := slot.WorkspacePath()
	if raw, ok := cmd["workspacePath"]; ok && raw != nil {
		wps, _ := raw.(string)
		clean, valid := absPath(wps)
		if !valid {
			return errors.New("Enter an absolute working directory path.")
		}
		workspacePath = clean
	}
	st := slot.State()
	if st.IsCompacting || st.IsNavigatingTree {
		return errors.New("Wait for compaction or tree navigation to finish before forking.")
	}
	target := entryID
	if idx, err := slot.LoadIndex(); err == nil && idx != nil {
		if hist := slot.HistoryFor(idx); hist != nil {
			if remapped := hist.ActionTarget(entryID); remapped != "" {
				target = remapped
			}
		}
		if entry, ok := idx.ByID[target]; ok {
			msg, _ := jsonutil.Map(entry["message"])
			role := jsonutil.Str(msg, "role")
			if jsonutil.Str(entry, "type") != "message" || (role != "user" && role != "assistant") {
				return errors.New("Select a saved user or assistant message to fork.")
			}
		} else {
			return errors.New("Select a saved user or assistant message to fork.")
		}
	}
	windowed := false
	if obs := slot.Observer(c.id); obs != nil {
		windowed = obs.Windowed
	}
	res, err := s.manager.ForkSession(context.Background(), slot, target, workspacePath)
	if err != nil {
		return err
	}
	newSlot := res.Slot
	var attachMode string
	if windowed {
		_, mode, err := newSlot.AttachObserver(c.id, c.user, c.sendRawEvent, nil, "", &protocol.TranscriptAttachment{}, "transcript_sync")
		if err != nil {
			return err
		}
		attachMode = mode
	} else {
		newSlot.AttachSimple(c.id, c.user, c.sendRawEvent, false)
	}
	s.markAttached(c, newSlot.SessionID())
	s.broadcastSessionOpened(newSlot.SessionID(), newSlot.WorkspacePath(), c.user, c.id)
	resp := map[string]any{
		"sessionId":     newSlot.SessionID(),
		"workspacePath": newSlot.WorkspacePath(),
		"workspace":     s.workspaceInfo(newSlot.WorkspacePath()),
		"meta":          newSlot.Meta(),
		"commands":      newSlot.Commands(),
		"cancelled":     false,
	}
	if res.SelectedText != nil {
		resp["selectedText"] = *res.SelectedText
	}
	if attachMode != "" {
		resp["restoreMode"] = attachMode
	}
	c.sendResponse(id, true, resp, "")
	if !windowed {
		s.attachBaseline(newSlot, newSlot.Observer(c.id))
	}
	return nil
}

func (s *Server) handleTranscriptCommand(c *Client, id string, slot *session.Slot, typ string, cmd map[string]any) error {
	q, entryIDs, leafID, err := validateTranscriptCommand(typ, cmd)
	if err != nil {
		return err
	}
	if slot.Observer(c.id) == nil {
		return errors.New("Open the session before reading its transcript")
	}
	if typ == "get_entry_content" {
		win, err := slot.TranscriptContent(entryIDs, leafID)
		if err != nil {
			return err
		}
		c.sendResponse(id, true, win, "")
		return nil
	}
	win, err := slot.TranscriptWindow(q)
	if err != nil {
		return err
	}
	c.sendResponse(id, true, win, "")
	return nil
}

func (s *Server) treeData(slot *session.Slot) (*protocol.GetTreeResponseData, error) {
	idx, err := slot.LoadIndex()
	if err != nil {
		return nil, err
	}
	data := idx.BuildTree()
	return &data, nil
}

func (s *Server) handleNavigateTree(c *Client, id string, slot *session.Slot, cmd map[string]any) error {
	targetID := strField(cmd, "targetId")
	if targetID == "" {
		return errors.New("targetId is required")
	}
	summarize := boolField(cmd, "summarize")
	slot.PublishRecord(map[string]any{"type": "tree_navigation_start", "targetId": targetID, "summarizing": summarize})
	slot.SetTreeNavigation(true, summarize)
	options := map[string]any{}
	if v, ok := cmd["summarize"]; ok {
		options["summarize"] = v
	}
	if v, ok := cmd["customInstructions"]; ok {
		options["customInstructions"] = v
	}
	if v, ok := cmd["replaceInstructions"]; ok {
		options["replaceInstructions"] = v
	}
	if v, ok := cmd["label"]; ok {
		options["label"] = v
	}
	result, err := slot.BridgeNavigate(context.Background(), targetID, options)
	slot.SetTreeNavigation(false, false)
	slot.PublishRecord(map[string]any{"type": "tree_navigation_end"})
	if err != nil {
		return err
	}
	cancelled, _ := result["cancelled"].(bool)
	resp := map[string]any{"cancelled": cancelled}
	if editorText, ok := result["editorText"].(string); ok {
		resp["editorText"] = editorText
	}
	if !cancelled {
		if chat := slot.Chat(); chat != nil {
			if idx, err := slot.LoadIndex(); err == nil && idx != nil {
				branch := idx.BranchPath(targetID)
				if len(branch) > 0 {
					last := branch[len(branch)-1]
					if jsonutil.Str(last, "type") == "message" {
						if msg, ok := jsonutil.Map(last["message"]); ok && jsonutil.Str(msg, "role") == "user" {
							if sub, ok := jsonutil.Map(last["submission"]); ok {
								subID := jsonutil.Str(sub, "id")
								if subID != "" && session.HasStagedChatPost(branch, subID) {
									_, _ = slot.BridgeAppendEntry(context.Background(), session.ChatPostRewound, subID)
								}
							}
						}
					}
				}
			}
			chat.ResetBranch()
		}
		_ = slot.RefreshState(context.Background())
		slot.RefreshInternal(context.Background())
		slot.InvalidateReplay()
		for _, obs := range slot.Observers() {
			if obs.Attached {
				s.attachBaseline(slot, obs)
			}
		}
	}
	c.sendResponse(id, true, resp, "")
	return nil
}

func (s *Server) handleSetTreeLabel(c *Client, id string, slot *session.Slot, cmd map[string]any) error {
	entryID := strField(cmd, "entryId")
	if entryID == "" {
		return errors.New("entryId is required")
	}
	labelRaw := strField(cmd, "label")
	var labelPtr *string
	if labelRaw != "" {
		l := labelRaw
		labelPtr = &l
	}
	if _, err := slot.BridgeSetTreeLabel(context.Background(), entryID, labelPtr); err != nil {
		return err
	}
	c.sendResponse(id, true, map[string]any{"success": true}, "")
	return nil
}

func (s *Server) handleBash(c *Client, id string, slot *session.Slot, cmd map[string]any) error {
	command := strField(cmd, "command")
	sid := slot.SessionID()
	s.bashMu.Lock()
	if s.bashRunning[sid] {
		s.bashMu.Unlock()
		return errors.New("bash_already_running")
	}
	s.bashRunning[sid] = true
	ctx, cancel := context.WithCancel(context.Background())
	s.bashCancels[sid] = cancel
	s.bashMu.Unlock()
	defer func() {
		s.bashMu.Lock()
		delete(s.bashRunning, sid)
		delete(s.bashCancels, sid)
		s.bashMu.Unlock()
		cancel()
	}()
	client := slot.Client()
	if client == nil {
		return errors.New("Bash execution is unavailable")
	}
	res, err := client.Bash(ctx, command, boolField(cmd, "excludeFromContext"))
	if err != nil {
		return err
	}
	c.sendResponse(id, true, map[string]any{"result": res}, "")
	return nil
}

func (s *Server) cancelBash(sessionID string) {
	s.bashMu.Lock()
	cancel := s.bashCancels[sessionID]
	s.bashMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Server) reloadSlot(c *Client, slot *session.Slot) {
	// Close and reopen from the persisted session file.
	file := slot.SessionFile()
	ws := slot.WorkspacePath()
	oldID := slot.SessionID()
	observers := slot.Observers()
	_ = s.manager.CloseSession(context.Background(), oldID)
	res, err := s.manager.OpenSession(context.Background(), ws, session.OpenOptions{SessionFile: file, SessionID: oldID})
	if err != nil {
		return
	}
	newSlot := res.Slot
	for _, obs := range observers {
		if obs.ClientID == c.id {
			ns := newSlot.AttachSimple(c.id, c.user, c.sendRawEvent, obs.Windowed)
			s.attachBaseline(newSlot, ns)
			s.markAttached(c, newSlot.SessionID())
		}
	}
}

func buildTreeNodes(idx *session.Index) []map[string]any {
	entries := idx.Entries
	children := map[string][]string{}
	var roots []string
	for _, e := range entries {
		id, _ := e["id"].(string)
		if id == "" {
			continue
		}
		pid, _ := e["parentId"].(string)
		if pid == "" {
			roots = append(roots, id)
		} else {
			children[pid] = append(children[pid], id)
		}
	}
	byID := map[string]map[string]any{}
	for _, e := range entries {
		if id, _ := e["id"].(string); id != "" {
			byID[id] = e
		}
	}
	labelOf := map[string]string{}
	for _, e := range entries {
		if typ, _ := e["type"].(string); typ == "label" {
			if target, _ := e["targetId"].(string); target != "" {
				if lbl, ok := e["label"].(string); ok && lbl != "" {
					labelOf[target] = lbl
				} else {
					delete(labelOf, target)
				}
			}
		}
	}
	var build func(id string) map[string]any
	build = func(id string) map[string]any {
		e := byID[id]
		node := map[string]any{"id": id, "entry": e}
		if typ, _ := e["type"].(string); typ != "" {
			node["type"] = typ
		}
		if lbl, ok := labelOf[id]; ok {
			node["label"] = lbl
		}
		kids := make([]map[string]any, 0, len(children[id]))
		for _, cid := range children[id] {
			kids = append(kids, build(cid))
		}
		node["children"] = kids
		return node
	}
	out := make([]map[string]any, 0, len(roots))
	for _, r := range roots {
		out = append(out, build(r))
	}
	return out
}

var _ = json.Marshal
var _ = store.ResolvePath
var _ = time.Now
