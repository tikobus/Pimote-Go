package server

import (
	"compress/gzip"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/andybalholm/brotli"

	"pimote/internal/config"
	"pimote/internal/session"
	"pimote/internal/store"
)

// ---------------------------------------------------------------------------
// Internal extension event bridge (authenticated loopback endpoint)
// ---------------------------------------------------------------------------

type panelNamespaces struct {
	order []string
	cards map[string][]map[string]any
}

func newPanelNamespaces() *panelNamespaces {
	return &panelNamespaces{cards: map[string][]map[string]any{}}
}

const (
	staticHostDirName = "static-host"
	fileDownloadDir   = "file-downloads"
)

var safeStoreIDRe = regexp.MustCompile(`[^a-zA-Z0-9._-]`)

func safeStoreID(id string) string {
	return safeStoreIDRe.ReplaceAllString(id, "_")
}

func (s *Server) noteRequestHost(host string) {
	if host == "" {
		return
	}
	s.hostMu.Lock()
	changed := s.recentHost != host
	s.recentHost = host
	s.hostMu.Unlock()
	if changed {
		s.manager.SetEnv(s.runtimeEnvForHost(host))
	}
}

func (s *Server) runtimeEnvForHost(host string) []string {
	if host == "" {
		h := s.cfg.Host
		if h == "" || h == "0.0.0.0" || h == "::" {
			h = "127.0.0.1"
		}
		if !strings.Contains(h, ":") || strings.Count(h, ":") > 1 {
			h = fmt.Sprintf("%s:%d", strings.Trim(h, "[]"), s.cfg.Port)
		}
		host = h
	}
	env := append([]string{}, os.Environ()...)
	env = append(env,
		"PIMOTE_STATE_DIR="+config.StateDir(),
		"PIMOTE_EVENT_URL=http://"+host,
		"PIMOTE_EVENT_TOKEN="+s.eventToken,
	)
	return env
}

func (s *Server) checkEventToken(r *http.Request) bool {
	token := r.URL.Query().Get("token")
	if token == "" || s.eventToken == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(token), []byte(s.eventToken)) == 1
}

func (s *Server) handleInternalEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	if !s.checkEventToken(r) {
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}
	var envelope map[string]any
	dec := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024))
	dec.UseNumber()
	if err := dec.Decode(&envelope); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}
	sid := stringField(envelope, "sessionId")
	kind := stringField(envelope, "kind")
	if sid == "" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	slot := s.manager.ByID(sid)
	switch kind {
	case "panels":
		msg := envelope["message"]
		if slot == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if s.applyPanelMessage(sid, msg) {
			s.broadcastToObservers(slot, s.panelUpdateEvent(sid))
		}
	case "navigate":
		urlStr := stringField(envelope, "url")
		if slot == nil || urlStr == "" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		s.broadcastToObservers(slot, map[string]any{
			"type":      "pimote_navigate",
			"sessionId": sid,
			"url":       urlStr,
		})
	case "download_update":
		if slot == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		update, ok := envelope["update"].(map[string]any)
		if !ok {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if stringField(update, "sessionId") != sid {
			update["sessionId"] = sid
		}
		s.broadcastToObservers(slot, update)
	}
	w.WriteHeader(http.StatusNoContent)
}

func stringField(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func (s *Server) broadcastToObservers(slot interface {
	Observers() []*session.Observer
}, ev any) {
	for _, obs := range slot.Observers() {
		if obs.Attached {
			obs.Send(ev)
		}
	}
}

func (s *Server) applyPanelMessage(sessionID string, message any) bool {
	msg, ok := message.(map[string]any)
	if !ok {
		return false
	}
	namespace, ok := msg["namespace"].(string)
	if !ok {
		return false
	}
	typ, _ := msg["type"].(string)
	if typ != "cards" && typ != "clear" {
		return false
	}
	s.panelMu.Lock()
	defer s.panelMu.Unlock()
	state := s.panels[sessionID]
	if state == nil {
		state = newPanelNamespaces()
		s.panels[sessionID] = state
	}
	if typ == "clear" {
		delete(state.cards, namespace)
		for i, ns := range state.order {
			if ns == namespace {
				state.order = append(state.order[:i], state.order[i+1:]...)
				break
			}
		}
		return true
	}
	rawCards, ok := msg["cards"].([]any)
	if !ok {
		return false
	}
	snapshots := make([]map[string]any, 0, len(rawCards))
	for _, raw := range rawCards {
		card, ok := snapshotPanelCard(raw)
		if !ok {
			return false
		}
		snapshots = append(snapshots, card)
	}
	if _, exists := state.cards[namespace]; !exists {
		state.order = append(state.order, namespace)
	}
	state.cards[namespace] = snapshots
	return true
}

func isCardColor(v string) bool {
	switch v {
	case "accent", "active", "success", "warning", "error", "muted":
		return true
	}
	return false
}

func isBodySectionStyle(v string) bool {
	return v == "text" || v == "code" || v == "secondary"
}

func snapshotPanelCard(raw any) (map[string]any, bool) {
	value, ok := raw.(map[string]any)
	if !ok || value == nil {
		return nil, false
	}
	id, ok := value["id"].(string)
	if !ok {
		return nil, false
	}
	headerValue, ok := value["header"].(map[string]any)
	if !ok || headerValue == nil {
		return nil, false
	}
	title, ok := headerValue["title"].(string)
	if !ok {
		return nil, false
	}
	header := map[string]any{"title": title}
	snapshot := map[string]any{"id": id, "header": header}
	if colorRaw, exists := value["color"]; exists {
		color, ok := colorRaw.(string)
		if !ok || !isCardColor(color) {
			return nil, false
		}
		snapshot["color"] = color
	}
	if tagRaw, exists := headerValue["tag"]; exists {
		tag, ok := tagRaw.(string)
		if !ok {
			return nil, false
		}
		header["tag"] = tag
	}
	if bodyRaw, exists := value["body"]; exists {
		bodyArr, ok := bodyRaw.([]any)
		if !ok {
			return nil, false
		}
		body := make([]any, 0, len(bodyArr))
		for _, sectRaw := range bodyArr {
			sect, ok := sectRaw.(map[string]any)
			if !ok || sect == nil {
				return nil, false
			}
			content, okC := sect["content"].(string)
			style, okS := sect["style"].(string)
			if !okC || !okS || !isBodySectionStyle(style) {
				return nil, false
			}
			body = append(body, map[string]any{"content": content, "style": style})
		}
		snapshot["body"] = body
	}
	if footerRaw, exists := value["footer"]; exists {
		footerArr, ok := footerRaw.([]any)
		if !ok {
			return nil, false
		}
		footer := make([]any, 0, len(footerArr))
		for _, lineRaw := range footerArr {
			line, ok := lineRaw.(string)
			if !ok {
				return nil, false
			}
			footer = append(footer, line)
		}
		snapshot["footer"] = footer
	}
	if hrefRaw, exists := value["href"]; exists {
		href, ok := hrefRaw.(string)
		if !ok {
			return nil, false
		}
		snapshot["href"] = href
	}
	return snapshot, true
}

func (s *Server) mergedPanelCards(sessionID string) []map[string]any {
	s.panelMu.Lock()
	defer s.panelMu.Unlock()
	state := s.panels[sessionID]
	result := []map[string]any{}
	if state == nil {
		return result
	}
	for _, ns := range state.order {
		for _, card := range state.cards[ns] {
			copied := clonePanelCard(card)
			copied["id"] = ns + ":" + card["id"].(string)
			result = append(result, copied)
		}
	}
	return result
}

func clonePanelCard(card map[string]any) map[string]any {
	copied := map[string]any{"id": card["id"]}
	header := map[string]any{}
	if h, ok := card["header"].(map[string]any); ok {
		for k, v := range h {
			header[k] = v
		}
	}
	copied["header"] = header
	for _, key := range []string{"color", "href"} {
		if v, ok := card[key]; ok {
			copied[key] = v
		}
	}
	if body, ok := card["body"].([]any); ok {
		rows := make([]any, 0, len(body))
		for _, raw := range body {
			if sect, ok := raw.(map[string]any); ok {
				rows = append(rows, map[string]any{"content": sect["content"], "style": sect["style"]})
			}
		}
		copied["body"] = rows
	}
	if footer, ok := card["footer"].([]any); ok {
		lines := make([]any, len(footer))
		copy(lines, footer)
		copied["footer"] = lines
	}
	return copied
}

func (s *Server) panelUpdateEvent(sessionID string) map[string]any {
	return map[string]any{
		"type":      "panel_update",
		"sessionId": sessionID,
		"cards":     s.mergedPanelCards(sessionID),
	}
}

func (s *Server) clearSessionPanels(sessionID string) {
	s.panelMu.Lock()
	delete(s.panels, sessionID)
	s.panelMu.Unlock()
}

// ---------------------------------------------------------------------------
// Session JSON stores for static-host and file-download extensions
// ---------------------------------------------------------------------------

type staticHostCardMetadata struct {
	Title string  `json:"title"`
	Tag   *string `json:"tag,omitempty"`
	Color *string `json:"color,omitempty"`
}

type staticHostStoreEntry struct {
	Slug         string                 `json:"slug"`
	FolderPath   string                 `json:"folderPath"`
	CardMetadata staticHostCardMetadata `json:"cardMetadata"`
}

type staticHostStoreFile struct {
	Version int                    `json:"version"`
	Entries []staticHostStoreEntry `json:"entries"`
}

type downloadStoreEntry struct {
	ID            string  `json:"id"`
	SourcePath    string  `json:"sourcePath"`
	WorkspaceRoot string  `json:"workspaceRoot"`
	Filename      string  `json:"filename"`
	SizeBytes     float64 `json:"sizeBytes"`
}

type downloadStoreDocument struct {
	Version   int                  `json:"version"`
	Downloads []downloadStoreEntry `json:"downloads"`
}

func storeFilePath(kind, sessionID string) string {
	return filepath.Join(config.StateDir(), kind, safeStoreID(sessionID)+".json")
}

func readStaticHostStore(sessionID string) []staticHostStoreEntry {
	data, err := os.ReadFile(storeFilePath(staticHostDirName, sessionID))
	if err != nil {
		return nil
	}
	var doc staticHostStoreFile
	if err := json.Unmarshal(data, &doc); err != nil || doc.Version != 1 {
		return nil
	}
	out := make([]staticHostStoreEntry, 0, len(doc.Entries))
	for _, e := range doc.Entries {
		if e.Slug == "" || e.FolderPath == "" || e.CardMetadata.Title == "" {
			continue
		}
		if e.CardMetadata.Color != nil && !isCardColor(*e.CardMetadata.Color) {
			continue
		}
		out = append(out, e)
	}
	return out
}

func readDownloadStore(sessionID string) []downloadStoreEntry {
	data, err := os.ReadFile(storeFilePath(fileDownloadDir, sessionID))
	if err != nil {
		return nil
	}
	var doc downloadStoreDocument
	if err := json.Unmarshal(data, &doc); err != nil || doc.Version != 1 {
		return nil
	}
	out := make([]downloadStoreEntry, 0, len(doc.Downloads))
	for _, e := range doc.Downloads {
		if e.ID == "" || e.SourcePath == "" || e.WorkspaceRoot == "" || e.Filename == "" || e.SizeBytes < 0 {
			continue
		}
		out = append(out, e)
	}
	return out
}

func writeDownloadStore(sessionID string, entries []downloadStoreEntry) error {
	path := storeFilePath(fileDownloadDir, sessionID)
	if len(entries) == 0 {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	doc := downloadStoreDocument{Version: 1, Downloads: entries}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

type staticHostRegistration struct {
	SessionID  string
	Slug       string
	FolderPath string
	Metadata   staticHostCardMetadata
}

func (s *Server) liveSessionIDs() map[string]bool {
	out := map[string]bool{}
	for _, slot := range s.manager.All() {
		out[slot.SessionID()] = true
	}
	return out
}

func (s *Server) activeStaticHostEntries() []staticHostRegistration {
	live := s.liveSessionIDs()
	var out []staticHostRegistration
	for id := range live {
		for _, e := range readStaticHostStore(id) {
			out = append(out, staticHostRegistration{
				SessionID:  id,
				Slug:       e.Slug,
				FolderPath: e.FolderPath,
				Metadata:   e.CardMetadata,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].SessionID == out[j].SessionID {
			return out[i].Slug < out[j].Slug
		}
		return out[i].SessionID < out[j].SessionID
	})
	return out
}

func (s *Server) handleStaticHostEntries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	if !s.checkEventToken(r) {
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}
	entries := s.activeStaticHostEntries()
	list := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		meta := map[string]any{"title": e.Metadata.Title}
		if e.Metadata.Tag != nil {
			meta["tag"] = *e.Metadata.Tag
		}
		if e.Metadata.Color != nil {
			meta["color"] = *e.Metadata.Color
		}
		list = append(list, map[string]any{
			"sessionId":    e.SessionID,
			"slug":         e.Slug,
			"folderPath":   e.FolderPath,
			"cardMetadata": meta,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"entries": list})
}

func (s *Server) downloadItems(sessionID string) []map[string]any {
	entries := readDownloadStore(sessionID)
	items := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		items = append(items, map[string]any{
			"id":        e.ID,
			"filename":  e.Filename,
			"sizeBytes": int64(e.SizeBytes),
			"href":      "/d/" + e.ID,
		})
	}
	return items
}

func (s *Server) downloadSnapshotEvent(sessionID, cause string) map[string]any {
	return map[string]any{
		"type":      "download_update",
		"sessionId": sessionID,
		"cause":     cause,
		"downloads": s.downloadItems(sessionID),
	}
}

// ---------------------------------------------------------------------------
// Static-host HTTP route: /s/<slug>/*
// ---------------------------------------------------------------------------

var (
	staticHostMIME = map[string]string{
		".html":  "text/html; charset=utf-8",
		".htm":   "text/html; charset=utf-8",
		".js":    "application/javascript; charset=utf-8",
		".mjs":   "application/javascript; charset=utf-8",
		".css":   "text/css; charset=utf-8",
		".json":  "application/json; charset=utf-8",
		".txt":   "text/plain; charset=utf-8",
		".md":    "text/markdown; charset=utf-8",
		".svg":   "image/svg+xml",
		".png":   "image/png",
		".jpg":   "image/jpeg",
		".jpeg":  "image/jpeg",
		".gif":   "image/gif",
		".webp":  "image/webp",
		".ico":   "image/x-icon",
		".woff":  "font/woff",
		".woff2": "font/woff2",
		".ttf":   "font/ttf",
		".map":   "application/json; charset=utf-8",
	}
	staticPrefixRe        = regexp.MustCompile(`^/s/([a-z0-9-]+)/(.*)$`)
	staticPrefixNoSlashRe = regexp.MustCompile(`^/s/([a-z0-9-]+)$`)
)

const staticCompressMinBytes = 512

func staticSend404(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte("Not Found"))
}

func svgScriptPolicy(contentType string) string {
	mimeType := strings.ToLower(strings.TrimSpace(strings.SplitN(contentType, ";", 2)[0]))
	if strings.HasPrefix(mimeType, "image/") && strings.HasSuffix(mimeType, "+xml") {
		return "script-src 'none'"
	}
	return ""
}

func isCompressibleMIME(mimeType string) bool {
	base := strings.ToLower(strings.TrimSpace(strings.SplitN(mimeType, ";", 2)[0]))
	return strings.HasPrefix(base, "text/") || base == "application/javascript" || base == "application/json" || base == "image/svg+xml"
}

func negotiateEncoding(header string) string {
	if header == "" {
		return ""
	}
	brQ := -1.0
	gzipQ := -1.0
	for _, part := range strings.Split(header, ",") {
		fields := strings.Split(strings.TrimSpace(part), ";")
		token := strings.ToLower(strings.TrimSpace(fields[0]))
		if token != "br" && token != "gzip" {
			continue
		}
		q := 1.0
		for _, param := range fields[1:] {
			kv := strings.SplitN(strings.TrimSpace(param), "=", 2)
			if len(kv) == 2 && strings.ToLower(strings.TrimSpace(kv[0])) == "q" {
				parsed, err := strconv.ParseFloat(strings.TrimSpace(kv[1]), 64)
				if err != nil {
					q = 0
				} else {
					q = parsed
				}
			}
		}
		if token == "br" && q > brQ {
			brQ = q
		} else if token == "gzip" && q > gzipQ {
			gzipQ = q
		}
	}
	if brQ > 0 && brQ >= gzipQ {
		return "br"
	}
	if gzipQ > 0 {
		return "gzip"
	}
	return ""
}

func normalizeETag(tag string) string {
	tag = strings.TrimSpace(tag)
	return strings.TrimPrefix(tag, "W/")
}

func etagMatches(header, etag string) bool {
	if header == "" {
		return false
	}
	trimmed := strings.TrimSpace(header)
	if trimmed == "*" {
		return true
	}
	target := normalizeETag(etag)
	for _, candidate := range strings.Split(trimmed, ",") {
		if normalizeETag(candidate) == target {
			return true
		}
	}
	return false
}

func (s *Server) lookupStaticHost(slug string) *staticHostRegistration {
	for _, e := range s.activeStaticHostEntries() {
		if e.Slug == slug {
			copy := e
			return &copy
		}
	}
	return nil
}

func (s *Server) serveStaticHostRoute(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	rawPath := r.URL.EscapedPath()
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	if m := staticPrefixNoSlashRe.FindStringSubmatch(rawPath); m != nil {
		slug := m[1]
		if s.lookupStaticHost(slug) == nil {
			staticSend404(w)
			return true
		}
		w.Header().Set("Location", "/s/"+slug+"/")
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.WriteHeader(http.StatusMovedPermanently)
		return true
	}
	m := staticPrefixRe.FindStringSubmatch(rawPath)
	if m == nil {
		return false
	}
	slug := m[1]
	rawRemainder := m[2]
	reg := s.lookupStaticHost(slug)
	if reg == nil {
		staticSend404(w)
		return true
	}
	decoded, err := url.PathUnescape(rawRemainder)
	if err != nil {
		staticSend404(w)
		return true
	}
	if strings.Contains(decoded, "\\") || strings.Contains(decoded, "\x00") {
		staticSend404(w)
		return true
	}
	if strings.HasPrefix(decoded, "/") {
		staticSend404(w)
		return true
	}
	for _, segment := range strings.Split(decoded, "/") {
		if segment == ".." {
			staticSend404(w)
			return true
		}
	}
	folderPath := reg.FolderPath
	resolved := filepath.Join(folderPath, filepath.FromSlash(decoded))
	if resolved != folderPath && !strings.HasPrefix(resolved, folderPath+string(os.PathSeparator)) {
		staticSend404(w)
		return true
	}
	st, err := os.Stat(resolved)
	if err != nil {
		staticSend404(w)
		return true
	}
	if st.IsDir() {
		resolved = filepath.Join(resolved, "index.html")
		st, err = os.Stat(resolved)
		if err != nil {
			staticSend404(w)
			return true
		}
	}
	if !st.Mode().IsRegular() {
		staticSend404(w)
		return true
	}
	realTarget, err1 := filepath.EvalSymlinks(resolved)
	realFolder, err2 := filepath.EvalSymlinks(folderPath)
	if err1 != nil || err2 != nil {
		staticSend404(w)
		return true
	}
	if realTarget != realFolder && !strings.HasPrefix(realTarget, realFolder+string(os.PathSeparator)) {
		staticSend404(w)
		return true
	}
	ext := strings.ToLower(filepath.Ext(resolved))
	mimeType := staticHostMIME[ext]
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	svgPolicy := svgScriptPolicy(mimeType)
	etag := fmt.Sprintf("W/\"%x-%x\"", st.Size(), st.ModTime().UnixMilli())
	compressible := isCompressibleMIME(mimeType)
	encoding := ""
	if compressible && st.Size() >= staticCompressMinBytes {
		encoding = negotiateEncoding(r.Header.Get("Accept-Encoding"))
	}
	w.Header().Set("Content-Type", mimeType)
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	w.Header().Set("ETag", etag)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Add("Content-Security-Policy", "connect-src http: https:")
	w.Header().Add("Content-Security-Policy", "default-src 'self' data: blob:; script-src 'self' data: blob: 'unsafe-inline' 'unsafe-eval'; style-src 'self' data: blob: 'unsafe-inline'; connect-src 'self'; form-action 'self'")
	if svgPolicy != "" {
		w.Header().Add("Content-Security-Policy", svgPolicy)
	}
	if compressible {
		w.Header().Set("Vary", "Accept-Encoding")
	}
	if etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return true
	}
	if encoding != "" {
		w.Header().Set("Content-Encoding", encoding)
	} else {
		w.Header().Set("Content-Length", strconv.FormatInt(st.Size(), 10))
	}
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return true
	}
	file, err := os.Open(resolved)
	if err != nil {
		return true
	}
	defer file.Close()
	switch encoding {
	case "br":
		bw := brotli.NewWriter(w)
		_, _ = io.Copy(bw, file)
		_ = bw.Close()
		return true
	case "gzip":
		gz := gzip.NewWriter(w)
		_, _ = io.Copy(gz, file)
		_ = gz.Close()
		return true
	}
	_, _ = io.Copy(w, file)
	return true
}

// ---------------------------------------------------------------------------
// One-shot file download route: /d/<opaque-id>
// ---------------------------------------------------------------------------

var downloadPathRe = regexp.MustCompile(`^/d/([^/]+)$`)

func sendDownloadStatus(w http.ResponseWriter, status int) {
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
}

func asciiFilenameFallback(filename string) string {
	var b strings.Builder
	for _, r := range filename {
		if r < 0x20 || r > 0x7e || r == '"' || r == '\\' {
			b.WriteByte('_')
		} else {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "download"
	}
	return b.String()
}

func encodeRFC5987Filename(filename string) string {
	encoded := url.QueryEscape(filename)
	encoded = strings.ReplaceAll(encoded, "+", "%20")
	var b strings.Builder
	for i := 0; i < len(encoded); i++ {
		c := encoded[i]
		if c == '\'' || c == '(' || c == ')' || c == '*' {
			fmt.Fprintf(&b, "%%%02X", c)
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func contentDisposition(filename string) string {
	return fmt.Sprintf("attachment; filename=\"%s\"; filename*=UTF-8''%s", asciiFilenameFallback(filename), encodeRFC5987Filename(filename))
}

// downloadClaimMu serializes single-use claim removal across sessions.
var downloadClaimMu sync.Mutex

func (s *Server) claimDownload(id string) (*downloadStoreEntry, string, error) {
	downloadClaimMu.Lock()
	defer downloadClaimMu.Unlock()
	live := s.liveSessionIDs()
	for sessionID := range live {
		entries := readDownloadStore(sessionID)
		for i, entry := range entries {
			if entry.ID != id {
				continue
			}
			next := append(append([]downloadStoreEntry{}, entries[:i]...), entries[i+1:]...)
			if err := writeDownloadStore(sessionID, next); err != nil {
				return nil, "", err
			}
			claimed := entry
			return &claimed, sessionID, nil
		}
	}
	return nil, "", nil
}

func openDownloadSource(entry *downloadStoreEntry) (*os.File, string, error) {
	if entry.SourcePath == "" || entry.WorkspaceRoot == "" {
		return nil, "", errors.New("download source and workspace root must be paths")
	}
	source := entry.SourcePath
	if !filepath.IsAbs(source) {
		root := entry.WorkspaceRoot
		if !strings.HasSuffix(root, string(os.PathSeparator)) {
			root += string(os.PathSeparator)
		}
		source = root + source
	}
	real, err := filepath.EvalSymlinks(source)
	if err != nil {
		return nil, "", err
	}
	file, err := os.Open(real)
	if err != nil {
		return nil, "", err
	}
	st, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, "", err
	}
	if !st.Mode().IsRegular() {
		file.Close()
		return nil, "", errors.New("download source is not a regular file")
	}
	return file, filepath.Base(real), nil
}

func (s *Server) serveDownloadRoute(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	rawPath := r.URL.EscapedPath()
	if rawPath == "" {
		rawPath = r.URL.Path
	}
	m := downloadPathRe.FindStringSubmatch(rawPath)
	if m == nil {
		return false
	}
	id := m[1]
	claim, sessionID, err := s.claimDownload(id)
	if err != nil {
		sendDownloadStatus(w, http.StatusInternalServerError)
		return true
	}
	if claim == nil {
		sendDownloadStatus(w, http.StatusNotFound)
		return true
	}
	if slot := s.manager.ByID(sessionID); slot != nil {
		s.broadcastToObservers(slot, s.downloadSnapshotEvent(sessionID, "consumed"))
	}
	file, _, err := openDownloadSource(claim)
	if err != nil {
		sendDownloadStatus(w, http.StatusNotFound)
		return true
	}
	defer file.Close()
	st, err := file.Stat()
	if err != nil {
		sendDownloadStatus(w, http.StatusNotFound)
		return true
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", contentDisposition(claim.Filename))
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.FormatInt(st.Size(), 10))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, file)
	return true
}

var _ = mime.TypeByExtension
var _ = time.Now

// gcSessionStores mirrors the reference boot sweep of per-session JSON state
// documents (static-host and file-downloads): orphaned documents and abandoned
// temporary writes are removed only when session enumeration completed.
func (s *Server) gcSessionStores() {
	if s.store == nil {
		return
	}
	paths, complete := store.WorkspaceEnumerationPaths(s.cfg.Roots, s.cfg.ManagerRoot)
	if !complete {
		return
	}
	valid := map[string]bool{}
	for _, p := range paths {
		for _, rec := range s.store.ListRecords(p) {
			valid[rec.ID] = true
		}
	}
	gcSessionJSONStore(filepath.Join(config.StateDir(), staticHostDirName), valid)
	gcSessionJSONStore(filepath.Join(config.StateDir(), fileDownloadDir), valid)
}

func gcSessionJSONStore(storeDir string, valid map[string]bool) {
	entries, err := os.ReadDir(storeDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		name := entry.Name()
		isTemporary := strings.HasSuffix(name, ".json.tmp")
		isDocument := strings.HasSuffix(name, ".json")
		if !isTemporary && !isDocument {
			continue
		}
		if isDocument && valid[strings.TrimSuffix(name, ".json")] {
			continue
		}
		_ = os.Remove(filepath.Join(storeDir, name))
	}
}
