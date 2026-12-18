package server

import (
	"context"
	"errors"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"pimote/internal/config"
	"pimote/internal/jsonutil"
	"pimote/internal/protocol"
	"pimote/internal/session"
	"pimote/internal/store"
)

func (s *Server) dispatch(c *Client, id, typ string, cmd map[string]any) error {
	switch typ {
	case "list_workspaces":
		return s.handleListWorkspaces(c, id, cmd)
	case "list_repos":
		return s.handleListRepos(c, id)
	case "update_workspace":
		return s.handleUpdateWorkspace(c, id, cmd)
	case "list_workspace_parents":
		return s.handleListWorkspaceParents(c, id)
	case "create_workspace":
		return s.handleCreateWorkspace(c, id, cmd)
	case "list_sessions":
		return s.handleListSessions(c, id, cmd)
	case "search_launcher":
		return s.handleSearchLauncher(c, id, cmd)
	case "list_users":
		return s.handleListUsers(c, id)
	case "get_global_settings":
		c.sendResponse(id, true, s.globalSettingsManifest(), "")
		return nil
	case "get_integrations":
		browser := browserCapability(true)
		subagents := "unknown"
		slots := s.manager.All()
		for _, slot := range slots {
			if slot.ExtensionsBound() {
				subagents = "missing"
				break
			}
		}
		c.sendResponse(id, true, map[string]any{
			"browser":   browser,
			"subagents": subagents,
		}, "")
		return nil
	case "get_theme_catalog":
		c.sendResponse(id, true, map[string]any{
			"revision": 0, "themes": []any{}, "defaultThemeId": s.cfg.DefaultTheme, "diagnostics": []any{},
		}, "")
		return nil
	case "open_session":
		return s.handleOpenSession(c, id, cmd)
	case "close_session":
		return s.handleCloseSession(c, id, cmd)
	case "detach_session", "expire_draft":
		return s.handleDetachSession(c, id, cmd)
	case "delete_session":
		return s.handleDeleteSession(c, id, cmd)
	case "archive_session":
		return s.handleArchiveSession(c, id, cmd)
	case "rename_session":
		return s.handleRenameSession(c, id, cmd)
	case "view_session":
		return s.handleViewSession(c, id, cmd)
	case "list_session_invitees":
		return s.handleListSessionInvitees(c, id, cmd)
	case "invite_to_session":
		return s.handleInviteToSession(c, id, cmd)
	case "set_theme":
		return errors.New("theme preferences unavailable")
	case "list_instruction_variants":
		return s.handleInstructionVariants(c, id, cmd)
	case "file_get":
		data, err := readEditableFile(strField(cmd, "path"))
		if err != nil {
			return err
		}
		c.sendResponse(id, true, data, "")
		return nil
	case "file_put":
		data, err := writeEditableFile(strField(cmd, "path"), strField(cmd, "content"))
		if err != nil {
			return err
		}
		c.sendResponse(id, true, data, "")
		return nil
	case "create_persona_workspace":
		return s.handleCreatePersona(c, id, cmd)
	case "create_hub", "add_hub_member", "remove_hub_member", "disband_hub":
		return errors.New("Hubs are not supported")
	case "takeover_workspace":
		return s.handleTakeoverWorkspace(c, id, cmd)
	case "take_over_workspace":
		return s.handleTakeoverWorkspace(c, id, cmd)
	case "register_push", "unregister_push":
		c.sendResponse(id, true, nil, "")
		return nil
	case "kill_conflicting_sessions":
		for _, sid := range strSlice(cmd["sessionIds"]) {
			if slot := s.manager.ByID(sid); slot != nil {
				s.notifySessionClosed(slot, sid, "killed")
				_ = s.manager.CloseSession(context.Background(), sid)
			}
		}
		c.sendResponse(id, true, nil, "")
		return nil
	case "kill_conflicting_processes":
		sid := strField(cmd, "sessionId")
		slot := s.manager.ByID(sid)
		if slot == nil {
			c.sendResponse(id, false, nil, "Session not found: "+sid)
			return nil
		}
		pids := make([]int, 0)
		for _, raw := range strSlice(cmd["pids"]) {
			if n, err := strconv.Atoi(raw); err == nil {
				pids = append(pids, n)
			}
		}
		if rawList, ok := cmd["pids"].([]any); ok {
			pids = pids[:0]
			for _, v := range rawList {
				if n, ok := toInt64(v); ok {
					pids = append(pids, int(n))
				}
			}
		}
		count := killExternalPiProcesses(slot.WorkspacePath(), pids)
		c.sendResponse(id, true, map[string]any{"killedCount": count}, "")
		return nil
	case "register_app", "update_app", "remove_app", "resync_apps":
		return errors.New("Apps gateway is not configured")
	case "list_change_histories":
		c.sendResponse(id, true, map[string]any{"histories": []any{}}, "")
		return nil
	case "get_change_history_preview", "get_change_history", "get_change_patch", "get_change_transcript", "compare_change_history":
		return errors.New("Change history is unavailable")
	case "get_session_browsers":
		return s.handleGetSessionBrowsers(c, id, cmd)
	case "rotation_action", "reorder_sessions", "get_rotation":
		return s.handleRotation(c, id, typ, cmd)
	case "list_apps":
		c.sendResponse(id, true, map[string]any{"apps": []any{}, "sync": map[string]any{}}, "")
		return nil
	case "extension_ui_response":
		return s.handleUIResponse(c, id, cmd)
	case "login_list":
		c.sendResponse(id, true, map[string]any{"providers": []any{}}, "")
		return nil
	case "login_begin":
		return errors.New("No login providers are available")
	case "login_input", "login_cancel", "logout":
		c.sendResponse(id, true, nil, "")
		return nil
	case "call_bind", "call_end":
		return errors.New("Voice calls are unavailable")
	case "task_workspace":
		return errors.New("Invalid task workspace request")
	case "client_log":
		c.sendResponse(id, true, nil, "")
		return nil
	}
	if strings.HasPrefix(typ, "subagent_") {
		return errors.New("Subagents are not available")
	}
	if isSessionSurfaceCommand(typ) {
		return s.handleSessionCommand(c, id, typ, cmd)
	}
	return errors.New("Unknown command type: " + typ)
}

var sessionSurfaceCommands = map[string]bool{
	"get_recap_anchor": true, "request_recap": true, "mark_caught_up": true,
	"prompt": true, "steer": true, "follow_up": true,
	"recall_chat_message": true, "set_chat_hold": true, "set_chat_typing": true, "run_chat_now": true,
	"submit_chat_message": true,
	"abort":               true, "bash": true, "abort_bash": true,
	"set_model": true, "cycle_model": true, "get_available_models": true,
	"set_thinking_level": true, "cycle_thinking_level": true, "get_available_thinking_levels": true,
	"compact": true, "set_auto_compaction": true,
	"get_state": true, "get_messages": true, "get_session_stats": true, "get_session_meta": true,
	"get_commands": true, "complete_args": true, "complete_file_refs": true,
	"set_session_name": true, "dequeue_steering": true,
	"get_tree": true, "navigate_tree": true, "set_tree_label": true,
	"new_session": true, "fork": true,
	"get_transcript_window": true, "get_entry_content": true,
	"get_session_browsers": true, "get_context_preview": true,
}

func isSessionSurfaceCommand(typ string) bool {
	return sessionSurfaceCommands[typ]
}

func (s *Server) handleTakeoverWorkspace(c *Client, id string, cmd map[string]any) error {
	workspacePath := strField(cmd, "workspacePath")
	if workspacePath == "" {
		return errors.New("workspace_required")
	}
	res, err := s.manager.OpenSession(context.Background(), workspacePath, session.OpenOptions{})
	if err != nil {
		return err
	}
	slot := res.Slot
	slot.AttachSimple(c.id, c.user, c.sendRawEvent, false)
	s.markAttached(c, slot.SessionID())
	s.broadcastSessionOpened(slot.SessionID(), slot.WorkspacePath(), c.user, c.id)
	c.sendResponse(id, true, map[string]any{
		"sessionId":       slot.SessionID(),
		"workspacePath":   slot.WorkspacePath(),
		"workspace":       s.workspaceInfo(slot.WorkspacePath()),
		"killedProcesses": []any{},
	}, "")
	return nil
}

func (s *Server) handleListUsers(c *Client, id string) error {
	counts := map[string]int{"default": 0}
	for n := range s.connectedUsers() {
		if _, ok := counts[n]; !ok {
			counts[n] = 0
		}
	}
	for _, slot := range s.manager.All() {
		seen := map[string]bool{}
		for _, obs := range slot.Observers() {
			name := obs.Username
			if name == "" {
				name = "default"
			}
			if seen[name] {
				continue
			}
			seen[name] = true
			counts[name]++
		}
	}
	names := make([]string, 0, len(counts))
	for n := range counts {
		names = append(names, n)
	}
	sort.Strings(names)
	users := make([]map[string]any, 0, len(names))
	for _, n := range names {
		users = append(users, map[string]any{"name": n, "sessionCount": counts[n]})
	}
	c.sendResponse(id, true, map[string]any{"users": users}, "")
	return nil
}

func (s *Server) workspaceInfos() []protocol.WorkspaceInfo {
	return store.ScanWorkspaces(s.cfg.Roots, s.cfg.ManagerRoot, s.sessionRegistryPath())
}

func (s *Server) workspaceInfo(path string) *protocol.WorkspaceInfo {
	path = store.ResolvePath(path)
	for _, ws := range s.workspaceInfos() {
		if ws.Path == path {
			cp := s.enrichWorkspaceRow(ws)
			return &cp
		}
	}
	cp := s.enrichWorkspaceRow(protocol.WorkspaceInfo{
		Path:   path,
		Name:   baseName(path),
		Nature: "code",
		Tags:   []string{},
	})
	return &cp
}

func baseName(path string) string {
	trimmed := strings.TrimRight(path, "/\\")
	if i := strings.LastIndexAny(trimmed, "/\\"); i >= 0 {
		return trimmed[i+1:]
	}
	return trimmed
}

func (s *Server) registryEpoch() int64 { return time.Now().UnixMilli() }

func (s *Server) handleListWorkspaces(c *Client, id string, cmd map[string]any) error {
	workspaces := s.workspaceInfos()
	query := strings.ToLower(strings.TrimSpace(strField(cmd, "query")))
	includeArchived := boolField(cmd, "includeArchived")
	offset := intField(cmd, "offset", 0)
	if offset < 0 {
		offset = 0
	}
	limit := intField(cmd, "limit", 100)
	if limit < 1 {
		limit = 1
	}
	if limit > 200 {
		limit = 200
	}
	meta := s.collectWorkspaceMetadata(workspaces)
	ranked := s.rankWorkspaces(workspaces, meta, query, includeArchived)
	total := len(ranked)
	start := offset
	if start > total {
		start = total
	}
	end := start + limit
	if end > total {
		end = total
	}
	page := ranked[start:end]
	rows := make([]any, 0, len(page))
	for _, item := range page {
		if len(item.matched) > 0 {
			raw, _ := jsonutil.DeepCopy(item.row).(map[string]any)
			if raw == nil {
				raw = map[string]any{}
			}
			raw["matchedSessionIds"] = item.matched
			rows = append(rows, raw)
		} else {
			rows = append(rows, item.row)
		}
	}
	c.sendResponse(id, true, map[string]any{
		"epoch": s.registryEpoch(), "workspaces": rows, "roots": s.cfg.Roots,
		"managerRoot": s.cfg.ManagerRoot, "total": total, "orderToken": "default", "more": end < total,
	}, "")
	return nil
}

func (s *Server) handleListRepos(c *Client, id string) error {
	repos := []protocol.RepoInfo{}
	for _, ws := range s.workspaceInfos() {
		if ws.Repo != nil {
			repos = append(repos, *ws.Repo)
		}
		for _, r := range ws.Repos {
			repos = append(repos, r)
		}
	}
	c.sendResponse(id, true, map[string]any{"repos": repos}, "")
	return nil
}

func (s *Server) handleUpdateWorkspace(c *Client, id string, cmd map[string]any) error {
	path := store.ResolvePath(strField(cmd, "workspacePath"))
	if path == "" || path == "." {
		return errors.New("workspacePath is required")
	}
	patch := map[string]any{}
	if v, ok := cmd["favorite"].(bool); ok {
		patch["favorite"] = v
	}
	if v, ok := cmd["archived"].(bool); ok {
		patch["archived"] = v
	}
	if add := strSlice(cmd["addTags"]); len(add) > 0 || cmd["addTags"] != nil {
		patch["addTags"] = add
	}
	if rem := strSlice(cmd["removeTags"]); len(rem) > 0 || cmd["removeTags"] != nil {
		patch["removeTags"] = rem
	}
	if err := store.UpdateWorkspaceOverride(s.sessionRegistryPath(), path, patch); err != nil {
		return err
	}
	info := s.workspaceInfo(path)
	s.broadcast(map[string]any{
		"type": "workspaces_changed", "changed": []any{info}, "removedPaths": []string{}, "epoch": s.registryEpoch(),
	})
	c.sendResponse(id, true, nil, "")
	return nil
}

func (s *Server) handleListWorkspaceParents(c *Client, id string) error {
	paths := []string{}
	seen := map[string]bool{}
	var walk func(dir string, depth int)
	walk = func(dir string, depth int) {
		if depth > 6 || seen[dir] {
			return
		}
		seen[dir] = true
		paths = append(paths, dir)
		entries, err := readDirNames(dir)
		if err != nil {
			return
		}
		for _, name := range entries {
			if strings.HasPrefix(name, ".") || name == "node_modules" {
				continue
			}
			child := dir + "/" + name
			if isDir(child) {
				walk(child, depth+1)
			}
		}
	}
	for _, root := range s.cfg.Roots {
		expanded := config.ExpandHome(root)
		walk(store.ResolvePath(expanded), 0)
	}
	c.sendResponse(id, true, map[string]any{"paths": paths}, "")
	return nil
}

func validWorkspaceName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\")
}

func (s *Server) handleCreateWorkspace(c *Client, id string, cmd map[string]any) error {
	root := store.ResolvePath(strField(cmd, "root"))
	name := strField(cmd, "name")
	if !validWorkspaceName(name) {
		return errors.New("Invalid workspace name")
	}
	path, err := createCodeWorkspace(root, name, strField(cmd, "body"))
	if err != nil {
		return errors.New("Failed to create workspace: " + err.Error())
	}
	ws := s.workspaceInfo(path)
	s.broadcast(map[string]any{
		"type": "workspaces_changed", "changed": []any{ws}, "removedPaths": []string{}, "epoch": s.registryEpoch(),
	})
	c.sendResponse(id, true, map[string]any{"workspacePath": path}, "")
	return nil
}

func (s *Server) handleListSessions(c *Client, id string, cmd map[string]any) error {
	workspacePath := strField(cmd, "workspacePath")
	if workspacePath == "" {
		return errors.New("workspacePath is required")
	}
	includeArchived := boolField(cmd, "includeArchived")
	infos := s.sessionInfos(workspacePath, includeArchived)
	c.sendResponse(id, true, map[string]any{"sessions": infos}, "")
	return nil
}

func (s *Server) sessionInfos(workspacePath string, includeArchived bool) []protocol.SessionInfo {
	ws := store.ResolvePath(workspacePath)
	records := s.store.ListRecords(ws)
	infos := make([]protocol.SessionInfo, 0, len(records))
	seen := map[string]bool{}
	for _, rec := range records {
		archived := s.store.IsArchived(rec.Path)
		if archived && !includeArchived {
			continue
		}
		info := protocol.SessionInfo{
			ID:           rec.ID,
			Name:         rec.Name,
			Created:      rec.Created.UTC().Format("2006-01-02T15:04:05.000Z"),
			Modified:     rec.Modified.UTC().Format("2006-01-02T15:04:05.000Z"),
			MessageCount: rec.MessageCount,
			FirstMessage: rec.FirstMessage,
			Archived:     archived,
			CWD:          rec.CWD,
		}
		if slot := s.manager.ByID(rec.ID); slot != nil && !slot.Closed() {
			info = applyLiveInfo(info, slot)
		}
		infos = append(infos, info)
		seen[rec.ID] = true
	}
	for _, slot := range s.manager.All() {
		if slot.Closed() || seen[slot.SessionID()] {
			continue
		}
		if store.ResolvePath(slot.WorkspacePath()) != ws {
			continue
		}
		if sf := slot.SessionFile(); sf != "" && s.store.IsArchived(sf) && !includeArchived {
			continue
		}
		state := slot.State()
		info := protocol.SessionInfo{
			ID:           slot.SessionID(),
			Name:         state.SessionName,
			Created:      time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
			Modified:     time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
			MessageCount: state.MessageCount,
			CWD:          slot.WorkspacePath(),
		}
		infos = append(infos, applyLiveInfo(info, slot))
	}
	return infos
}

func applyLiveInfo(info protocol.SessionInfo, slot *session.Slot) protocol.SessionInfo {
	st := slot.Status()
	info.LiveStatus = &st
	if info.Name == "" {
		info.Name = slot.State().SessionName
	}
	users := map[string]bool{}
	for _, o := range slot.Observers() {
		if o.Attached && o.Username != "" {
			users[o.Username] = true
		}
	}
	names := make([]string, 0, len(users))
	for n := range users {
		names = append(names, n)
	}
	sort.Strings(names)
	info.OpenUsers = names
	info.CWD = slot.WorkspacePath()
	return info
}

func (s *Server) handleSearchLauncher(c *Client, id string, cmd map[string]any) error {
	query := strings.ToLower(strings.TrimSpace(strField(cmd, "query")))
	scope := strField(cmd, "scope")
	if scope == "" {
		scope = "all"
	}
	limit := intField(cmd, "limit", 10)
	if limit < 1 {
		limit = 1
	}
	if limit > 25 {
		limit = 25
	}
	includeArchived := boolField(cmd, "includeArchived")
	workspaces := []protocol.WorkspaceInfo{}
	order := []string{}
	if scope == "all" || scope == "workspaces" {
		for _, ws := range s.workspaceInfos() {
			if ws.Archived && !includeArchived {
				continue
			}
			if query == "" || strings.Contains(strings.ToLower(ws.Name), query) || strings.Contains(strings.ToLower(ws.Path), query) {
				if len(workspaces) < limit {
					workspaces = append(workspaces, ws)
					order = append(order, ws.Path)
				}
			}
		}
	}
	sessions := []map[string]any{}
	if scope == "all" || scope == "sessions" {
		type hit struct {
			info protocol.SessionInfo
			ws   string
		}
		var hits []hit
		for _, ws := range s.workspaceInfos() {
			for _, info := range s.sessionInfos(ws.Path, includeArchived) {
				if query != "" {
					if !strings.Contains(strings.ToLower(info.Name), query) &&
						!strings.Contains(strings.ToLower(info.FirstMessage), query) &&
						!strings.Contains(strings.ToLower(info.ID), query) {
						continue
					}
				}
				hits = append(hits, hit{info: info, ws: ws.Path})
			}
		}
		sort.SliceStable(hits, func(i, j int) bool { return hits[i].info.Modified > hits[j].info.Modified })
		for i, h := range hits {
			if i >= limit {
				break
			}
			sessions = append(sessions, map[string]any{
				"sessionId": h.info.ID, "workspacePath": h.ws, "workspaceName": baseName(h.ws),
				"name": h.info.Name, "firstMessage": h.info.FirstMessage,
				"modified": epochMillis(h.info.Modified), "archived": h.info.Archived,
			})
		}
	}
	c.sendResponse(id, true, map[string]any{
		"workspaceOrder": order, "workspaces": workspaces, "sessions": sessions,
		"tasks": []any{}, "archivedTasks": []any{},
	}, "")
	return nil
}

func epochMillis(iso string) int64 {
	if t, err := time.Parse("2006-01-02T15:04:05.000Z", iso); err == nil {
		return t.UnixMilli()
	}
	return 0
}

func (s *Server) notifySessionClosed(slot *session.Slot, sessionID, reason string) {
	ev := &protocol.SessionClosedEvent{Type: "session_closed", SessionID: sessionID}
	if reason != "" {
		ev.Reason = reason
	}
	if slot == nil {
		return
	}
	for _, o := range slot.Observers() {
		if o != nil && o.SendRaw != nil {
			o.SendRaw(ev)
		}
	}
}

func (s *Server) handleCloseSession(c *Client, id string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	if sid == "" {
		c.sendResponse(id, false, nil, "sessionId is required")
		return nil
	}
	slot := s.manager.ByID(sid)
	if slot != nil {
		wasObserver := slot.Observer(c.id) != nil
		s.notifySessionClosed(slot, sid, "")
		_ = s.manager.CloseSession(context.Background(), sid)
		if !wasObserver {
			_ = c.sendRawEvent(&protocol.SessionClosedEvent{Type: "session_closed", SessionID: sid})
		}
	} else {
		_ = c.sendRawEvent(&protocol.SessionClosedEvent{Type: "session_closed", SessionID: sid})
	}
	c.sendResponse(id, true, nil, "")
	return nil
}

func (s *Server) handleDetachSession(c *Client, id string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	if sid == "" {
		c.sendResponse(id, false, nil, "sessionId is required")
		return nil
	}
	if slot := s.manager.ByID(sid); slot != nil {
		slot.DetachObserver(c.id)
	}
	c.mu.Lock()
	delete(c.sessions, sid)
	c.mu.Unlock()
	c.sendResponse(id, true, nil, "")
	return nil
}

func (s *Server) handleDeleteSession(c *Client, id string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	ws := strField(cmd, "workspacePath")
	if sid == "" || ws == "" {
		c.sendResponse(id, false, nil, "sessionId and workspacePath are required")
		return nil
	}
	notFound := false
	_ = s.manager.WithOperation(context.Background(), sid, func() error {
		slot := s.manager.ByID(sid)
		var path string
		if slot != nil {
			path = slot.SessionFile()
		}
		if path == "" {
			if rec := s.store.FindRecord(sid, ws); rec != nil {
				path = rec.Path
			}
		}
		if slot != nil {
			s.notifySessionClosed(slot, sid, "killed")
			_ = s.manager.CloseSession(context.Background(), sid)
		}
		if path == "" {
			notFound = true
			return nil
		}
		_ = s.store.DeleteMetadata(path)
		if err := s.store.DeleteRecordFile(path); err != nil {
			return err
		}
		s.broadcast(&protocol.SessionDeletedEvent{Type: "session_deleted", SessionID: sid, WorkspacePath: ws})
		c.sendResponse(id, true, nil, "")
		return nil
	})
	if notFound {
		c.sendResponse(id, false, nil, "Session not found: "+sid)
	}
	return nil
}

func (s *Server) handleArchiveSession(c *Client, id string, cmd map[string]any) error {
	ws := strField(cmd, "workspacePath")
	archived := boolField(cmd, "archived")
	ids := strSlice(cmd["sessionIds"])
	if sid := strField(cmd, "sessionId"); sid != "" && len(ids) == 0 {
		ids = append(ids, sid)
	}
	if len(ids) == 0 || ws == "" {
		c.sendResponse(id, false, nil, "sessionIds and workspacePath are required")
		return nil
	}
	archivedCount := 0
	for _, sid := range ids {
		if err := s.manager.WithOperation(context.Background(), sid, func() error {
			slot := s.manager.ByID(sid)
			var path string
			if slot != nil {
				path = slot.SessionFile()
			}
			if path == "" {
				if rec := s.store.FindRecord(sid, ws); rec != nil {
					path = rec.Path
				}
			}
			if path == "" {
				return nil
			}
			if archived {
				if slot != nil && !slot.CanArchive() {
					return errors.New("Session is busy; wait for idle before archiving.")
				}
				if err := s.store.SetArchived([]string{path}, true); err != nil {
					return err
				}
				if slot != nil {
					s.notifySessionClosed(slot, sid, "archived")
					_ = s.manager.CloseSession(context.Background(), sid)
				}
			} else {
				if err := s.store.SetArchived([]string{path}, false); err != nil {
					return err
				}
			}
			s.broadcast(&protocol.SessionArchivedEvent{Type: "session_archived", SessionID: sid, WorkspacePath: ws, Archived: archived})
			archivedCount++
			return nil
		}); err != nil {
			return err
		}
	}
	c.sendResponse(id, true, map[string]any{"archived": archived, "count": archivedCount}, "")
	return nil
}

func (s *Server) handleRenameSession(c *Client, id string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	name := strings.TrimSpace(strField(cmd, "name"))
	ws := strField(cmd, "workspacePath")
	if sid == "" || ws == "" {
		c.sendResponse(id, false, nil, "sessionId and workspacePath are required")
		return nil
	}
	if name == "" {
		c.sendResponse(id, false, nil, "name is required")
		return nil
	}
	if slot := s.manager.ByID(sid); slot != nil {
		if err := slot.SetSessionName(context.Background(), name); err != nil {
			return err
		}
	} else {
		rec := s.store.FindRecord(sid, ws)
		if rec == nil {
			c.sendResponse(id, false, nil, "Session not found: "+sid)
			return nil
		}
		if err := store.AppendSessionInfo(rec.Path, name); err != nil {
			return err
		}
		s.store.Invalidate(rec.Path)
	}
	s.broadcast(&protocol.SessionRenamedEvent{Type: "session_renamed", SessionID: sid, WorkspacePath: ws, Name: name})
	c.sendResponse(id, true, map[string]any{"name": name}, "")
	return nil
}

func (s *Server) handleGetSessionBrowsers(c *Client, id string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	slot := s.manager.ByID(sid)
	if slot == nil || !c.isAttachedTo(slot) {
		return errors.New("Open the session before viewing its browsers")
	}
	names, err := listBrowsers(browserNamespace(sid))
	if err != nil {
		return err
	}
	c.sendResponse(id, true, map[string]any{"names": names, "key": c.browserKey}, "")
	return nil
}

func (s *Server) handleRotation(c *Client, id, typ string, cmd map[string]any) error {
	switch typ {
	case "get_rotation":
		c.sendResponse(id, true, map[string]any{"enabled": false, "events": []any{}}, "")
		return nil
	case "reorder_sessions":
		c.sendResponse(id, true, map[string]any{"accepted": true, "orderVersion": 1}, "")
		return nil
	default:
		return errors.New("Session rotation is not available")
	}
}

func (s *Server) handleUIResponse(c *Client, id string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	slot := s.manager.ByID(sid)
	if slot == nil {
		c.sendResponse(id, false, nil, "Open the session before responding to this question")
		return nil
	}
	attached := c.isAttachedTo(slot)
	if err := slot.RespondToUI(c.id, cmd, attached, c.user); err != nil {
		return err
	}
	c.sendResponse(id, true, nil, "")
	return nil
}

func (c *Client) isAttachedTo(slot *session.Slot) bool {
	if slot == nil {
		return false
	}
	if slot.Observer(c.id) != nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessions[slot.SessionID()]
}

var _ = jsonutil.Map

func (s *Server) connectedUsers() map[string]bool {
	out := map[string]bool{}
	for _, c := range s.snapshotClients() {
		if c.user != "" {
			out[c.user] = true
		}
	}
	return out
}

func (s *Server) globalSettingsManifest() map[string]any {
	agentDir := config.AgentDir()
	paths := []string{
		filepath.Join(agentDir, "AGENTS.md"),
		filepath.Join(agentDir, "settings.json"),
		config.ConfigPath(),
	}
	files := make([]map[string]any, 0, len(paths))
	seen := map[string]bool{}
	for _, p := range paths {
		p = filepath.Clean(p)
		canonical := p
		if resolved, err := filepath.EvalSymlinks(p); err == nil {
			canonical = resolved
		}
		if seen[canonical] {
			continue
		}
		seen[canonical] = true
		files = append(files, map[string]any{"path": p, "label": filepath.Base(p)})
	}
	return map[string]any{"files": files}
}

func (s *Server) handleInstructionVariants(c *Client, id string, cmd map[string]any) error {
	workspacePath := strField(cmd, "workspacePath")
	if workspacePath == "" {
		return errors.New("path is required")
	}
	data, err := listInstructionVariants(workspacePath)
	if err != nil {
		return err
	}
	c.sendResponse(id, true, data, "")
	return nil
}

func (s *Server) handleCreatePersona(c *Client, id string, cmd map[string]any) error {
	root := store.ResolvePath(strField(cmd, "root"))
	name := strField(cmd, "name")
	if !validWorkspaceName(name) {
		return errors.New("Invalid workspace name")
	}
	description := strField(cmd, "description")
	personaText := strField(cmd, "personaText")
	path, err := seedPersonaWorkspace(root, name, description, personaText)
	if err != nil {
		return errors.New("Failed to create persona: " + err.Error())
	}
	ws := s.workspaceInfo(path)
	s.broadcast(map[string]any{
		"type": "workspaces_changed", "changed": []any{ws}, "removedPaths": []string{}, "epoch": s.registryEpoch(),
	})
	c.sendResponse(id, true, map[string]any{"workspacePath": path}, "")
	return nil
}

func (s *Server) handleListSessionInvitees(c *Client, id string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	slot := s.manager.ByID(sid)
	if slot == nil {
		c.sendResponse(id, true, map[string]any{"users": []string{}}, "")
		return nil
	}
	set := map[string]bool{}
	for _, obs := range slot.Observers() {
		if obs.Username != "" {
			set[obs.Username] = true
		}
	}
	users := make([]string, 0, len(set))
	for u := range set {
		users = append(users, u)
	}
	sort.Strings(users)
	c.sendResponse(id, true, map[string]any{"users": users}, "")
	return nil
}

func (s *Server) handleInviteToSession(c *Client, id string, cmd map[string]any) error {
	sid := strField(cmd, "sessionId")
	target := strField(cmd, "user")
	slot := s.manager.ByID(sid)
	if slot == nil {
		return errors.New("This user is not available for an invitation.")
	}
	state := slot.State()
	invitation := map[string]any{
		"type": "session_invitation", "sessionId": sid, "workspacePath": slot.WorkspacePath(),
		"sessionName": state.SessionName, "fromUser": c.user,
	}
	sent := false
	for _, other := range s.snapshotClients() {
		if other.user == target && other.Send(invitation) {
			sent = true
		}
	}
	if !sent {
		return errors.New("This user is not available for an invitation.")
	}
	c.sendResponse(id, true, nil, "")
	return nil
}
