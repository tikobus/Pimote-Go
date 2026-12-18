package server

import (
	"sort"
	"strings"

	"pimote/internal/protocol"
)

type workspaceSessionMeta struct {
	id           string
	nameLower    string
	firstLower   string
	archived     bool
	modifiedMill int64
}

type workspaceMeta struct {
	lastActivity int64
	activeCount  int
	sessions     []workspaceSessionMeta
}

func (s *Server) collectWorkspaceMetadata(workspaces []protocol.WorkspaceInfo) map[string]*workspaceMeta {
	liveCounts := map[string]int{}
	for _, slot := range s.manager.All() {
		if slot.Closed() {
			continue
		}
		liveCounts[slot.WorkspacePath()]++
	}
	meta := map[string]*workspaceMeta{}
	for _, ws := range workspaces {
		m := &workspaceMeta{activeCount: liveCounts[ws.Path]}
		for _, rec := range s.store.ListRecords(ws.Path) {
			modified := rec.Modified.UnixMilli()
			if rec.LastActivity.After(rec.Modified) {
				modified = rec.LastActivity.UnixMilli()
			}
			if modified > m.lastActivity {
				m.lastActivity = modified
			}
			m.sessions = append(m.sessions, workspaceSessionMeta{
				id:           rec.ID,
				nameLower:    strings.ToLower(rec.Name),
				firstLower:   strings.ToLower(rec.FirstMessage),
				archived:     s.store.IsArchived(rec.Path),
				modifiedMill: modified,
			})
		}
		meta[ws.Path] = m
	}
	return meta
}

func wsNameRank(name, query string) int {
	lower := strings.ToLower(name)
	if lower == query {
		return 6
	}
	if strings.HasPrefix(lower, query) {
		return 5
	}
	if strings.Contains(lower, query) {
		return 4
	}
	return 0
}

func wsTargetRank(row protocol.WorkspaceInfo, query string) int {
	if query == "" {
		return 1
	}
	rank := wsNameRank(row.Name, query)
	if row.Persona != nil && row.Persona.Name != "" {
		if r := wsNameRank(row.Persona.Name, query); r > rank {
			rank = r
		}
	}
	if rank > 0 {
		return rank
	}
	for _, tag := range row.Tags {
		if strings.Contains(strings.ToLower(tag), query) {
			return 3
		}
	}
	if strings.Contains(strings.ToLower(row.Path), query) {
		return 1
	}
	return 0
}

type rankedWorkspace struct {
	row      protocol.WorkspaceInfo
	matched  []string
	rank     int
	activity int64
}

func (s *Server) rankWorkspaces(workspaces []protocol.WorkspaceInfo, meta map[string]*workspaceMeta, query string, includeArchived bool) []rankedWorkspace {
	var matches []rankedWorkspace
	for _, ws := range workspaces {
		if ws.Archived && !includeArchived {
			continue
		}
		m := meta[ws.Path]
		row := ws
		activity := int64(0)
		if m != nil {
			activity = m.lastActivity
			if m.lastActivity > 0 {
				row.LastActivity = m.lastActivity
			}
			row.ActiveSessionCount = m.activeCount
		}
		if m != nil && m.activeCount > 0 {
			// Live sessions fold in at query time so running workspaces sort
			// to the top regardless of session flush cadence.
			activity = 1 << 62
		}
		rank := wsTargetRank(ws, query)
		var matched []string
		if query != "" && rank <= 1 {
			if m != nil {
				for _, sess := range m.sessions {
					if sess.archived && !includeArchived {
						continue
					}
					if strings.Contains(sess.nameLower, query) || strings.Contains(sess.firstLower, query) {
						matched = append(matched, sess.id)
					}
				}
			}
			if len(matched) > 0 {
				rank = 2
			} else if rank == 0 {
				continue
			}
		}
		matches = append(matches, rankedWorkspace{row: row, matched: matched, rank: rank, activity: activity})
	}
	sort.SliceStable(matches, func(i, j int) bool {
		a, b := matches[i], matches[j]
		if a.rank != b.rank {
			return a.rank > b.rank
		}
		if a.row.Favorite != b.row.Favorite {
			return a.row.Favorite
		}
		if a.activity != b.activity {
			return a.activity > b.activity
		}
		an, bn := strings.ToLower(a.row.Name), strings.ToLower(b.row.Name)
		if an != bn {
			return an < bn
		}
		return a.row.Path < b.row.Path
	})
	return matches
}

// enrichWorkspaceRow attaches derived session metadata to a single workspace
// row (used for workspaces_changed deltas and response payloads).
func (s *Server) enrichWorkspaceRow(row protocol.WorkspaceInfo) protocol.WorkspaceInfo {
	meta := s.collectWorkspaceMetadata([]protocol.WorkspaceInfo{row})
	if m := meta[row.Path]; m != nil {
		if m.lastActivity > 0 {
			row.LastActivity = m.lastActivity
		}
		row.ActiveSessionCount = m.activeCount
	}
	return row
}
