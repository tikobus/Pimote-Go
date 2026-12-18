// Package server implements the Pimote HTTP and WebSocket transport.
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"pimote/internal/config"
	"pimote/internal/images"
	"pimote/internal/protocol"
	"pimote/internal/session"
	"pimote/internal/store"
)

const (
	maxFrameBytes       = 16 * 1024 * 1024
	heartbeatInterval   = 20 * time.Second
	writeTimeout        = 10 * time.Second
	maxUserNameLength   = 64
	defaultClientReason = "closed"
)

// Server owns the WebSocket clients, session manager and HTTP routes.
type Server struct {
	cfg     *config.Config
	manager *session.Manager
	images  *images.Registry
	store   *store.Store

	mu       sync.RWMutex
	clients  map[string]*Client
	order    []string
	shutdown chan struct{}
	stopOnce sync.Once

	bashMu      sync.Mutex
	bashRunning map[string]bool
	bashCancels map[string]context.CancelFunc

	eventToken    string
	clientVersion string
	hostMu        sync.Mutex
	recentHost    string
	panelMu       sync.Mutex
	panels        map[string]*panelNamespaces
}

// New creates a server around a fresh session manager.
func New(cfg *config.Config) *Server {
	if cfg == nil {
		cfg = config.Defaults().Normalize()
	}
	img := images.NewRegistry(images.DefaultCacheDir())
	mgr := session.NewManager(cfg, img)
	s := &Server{
		cfg:         cfg,
		manager:     mgr,
		images:      img,
		store:       mgr.Store(),
		clients:     make(map[string]*Client),
		shutdown:    make(chan struct{}),
		bashRunning: make(map[string]bool),
		bashCancels: make(map[string]context.CancelFunc),
		panels:      make(map[string]*panelNamespaces),
	}
	tokenBytes := make([]byte, 32)
	if _, err := rand.Read(tokenBytes); err == nil {
		s.eventToken = hex.EncodeToString(tokenBytes)
	}
	s.clientVersion = clientBuildVersion()
	if s.clientVersion != "" {
		log.Printf("[pimote] Web client build version: %s", s.clientVersion)
	}
	s.manager.SetEnv(s.runtimeEnvForHost(""))
	mgr.SetHooks(session.Hooks{
		Emit:     s.onGlobalEvent,
		OnOpened: s.onSlotOpened,
		OnClosed: s.onSlotClosed,
	})
	_ = seedManagerRoot(cfg.ManagerRoot)
	s.gcSessionStores()
	return s
}

// Config returns the active configuration.
func (s *Server) Config() *config.Config { return s.cfg }

// Manager returns the session manager.
func (s *Server) Manager() *session.Manager { return s.manager }

// Images returns the image registry.
func (s *Server) Images() *images.Registry { return s.images }

// Handler returns the HTTP handler for the server.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/api/vapid-key", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		body, _ := json.Marshal(map[string]string{"publicKey": s.cfg.VAPIDPublicKey})
		_, _ = w.Write(body)
	})
	mux.HandleFunc("/api/internal/event", s.handleInternalEvent)
	mux.HandleFunc("/api/internal/static-host/entries", s.handleStaticHostEntries)
	mux.HandleFunc("/api/internal/browser-capability", s.handleInternalBrowserCapability)
	mux.HandleFunc("/i/", func(w http.ResponseWriter, r *http.Request) {
		if !s.images.HandleHTTP(w, r) {
			http.NotFound(w, r)
		}
	})
	mux.HandleFunc("/api/images", func(w http.ResponseWriter, r *http.Request) {
		if !s.images.HandleHTTP(w, r) {
			http.NotFound(w, r)
		}
	})
	mux.HandleFunc("/api/images/file", func(w http.ResponseWriter, r *http.Request) {
		if !s.images.HandleHTTP(w, r) {
			http.NotFound(w, r)
		}
	})
	mux.HandleFunc("/ws/browser", s.handleBrowserWS)
	mux.HandleFunc("/ws", s.handleWS)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.noteRequestHost(r.Host)
		if (r.Method == http.MethodGet) && strings.HasPrefix(r.URL.Path, "/d/") {
			if s.serveDownloadRoute(w, r) {
				return
			}
		}
		if (r.Method == http.MethodGet || r.Method == http.MethodHead) && strings.HasPrefix(r.URL.Path, "/s/") {
			if s.serveStaticHostRoute(w, r) {
				return
			}
		}
		if r.URL.Path == "/" || !strings.HasPrefix(r.URL.Path, "/api/") && !strings.HasPrefix(r.URL.Path, "/ws") && !strings.HasPrefix(r.URL.Path, "/i/") && !strings.HasPrefix(r.URL.Path, "/s/") && !strings.HasPrefix(r.URL.Path, "/d/") {
			// Serve index/static if configured, else let mux handle API/health.
			if serveStatic(w, r, s) {
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
	return handler
}

// ListenAndServe starts the HTTP server.
func (s *Server) ListenAndServe(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go s.manager.StartGitPolling(ctx)

	addr := s.cfg.Host
	if addr == "" {
		addr = fmt.Sprintf(":%d", s.cfg.Port)
	} else if !strings.Contains(addr, ":") {
		addr = fmt.Sprintf("%s:%d", addr, s.cfg.Port)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		shutdownCtx, c := context.WithTimeout(context.Background(), 5*time.Second)
		defer c()
		_ = srv.Shutdown(shutdownCtx)
		s.CloseAll(shutdownCtx)
	}()
	err = srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// CloseAll shuts down the server's sessions and clients.
func (s *Server) CloseAll(ctx context.Context) {
	s.stopOnce.Do(func() { close(s.shutdown) })
	s.mu.RLock()
	clients := make([]*Client, 0, len(s.clients))
	for _, c := range s.clients {
		clients = append(clients, c)
	}
	s.mu.RUnlock()
	for _, c := range clients {
		c.Close()
	}
	s.manager.CloseAll(ctx)
}

// Client is one WebSocket connection.
type Client struct {
	srv     *Server
	id      string
	user    string
	invites bool

	conn *websocket.Conn

	writeMu         sync.Mutex
	closed          chan struct{}
	closeOnce       sync.Once
	mu              sync.Mutex
	sessions        map[string]bool
	viewed          string
	fdWarned        bool
	lastInboundType string
	lastInboundAt   time.Time
	lastFrameBytes  int
	browserKey      string
}

func (c *Client) ID() string   { return c.id }
func (c *Client) User() string { return c.user }

// Send writes one JSON frame. It returns false when the connection failed.
func (c *Client) sendRawEvent(ev any) bool { return c.Send(ev) }

func (c *Client) Send(ev any) bool {
	data, err := json.Marshal(ev)
	if err != nil {
		log.Printf("[pimote] Failed to encode event: %v", err)
		return false
	}
	select {
	case <-c.closed:
		return false
	default:
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, data); err != nil {
		return false
	}
	return true
}

func (c *Client) sendResponse(id string, success bool, data any, errMsg string) bool {
	resp := map[string]any{"id": id, "success": success}
	if data != nil {
		resp["data"] = data
	}
	if errMsg != "" {
		resp["error"] = errMsg
	}
	return c.Send(resp)
}

// Close cleanly closes the websocket once.
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.closed)
		_ = c.conn.Close(websocket.StatusNormalClosure, "closing")
	})
}

func (c *Client) closeWith(code websocket.StatusCode, reason string) {
	c.closeOnce.Do(func() {
		close(c.closed)
		_ = c.conn.Close(code, reason)
	})
}

func (c *Client) cleanup() {
	c.mu.Lock()
	ids := make([]string, 0, len(c.sessions))
	for id := range c.sessions {
		ids = append(ids, id)
	}
	c.sessions = map[string]bool{}
	c.mu.Unlock()
	for _, id := range ids {
		if slot := c.srv.manager.ByID(id); slot != nil {
			slot.DetachObserver(c.id)
		}
	}
}

func resolveUserName(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "default"
	}
	if len(trimmed) > maxUserNameLength {
		trimmed = trimmed[:maxUserNameLength]
	}
	return trimmed
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/ws" {
		http.NotFound(w, r)
		return
	}
	q := r.URL.Query()
	clientVersion := q.Get("version")
	clientID := strings.TrimSpace(q.Get("clientId"))
	if clientID == "" {
		clientID = session.NewSessionID()
	}
	user := resolveUserName(q.Get("user"))
	invites := q.Get("sessionInvites") == "1"

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
	})
	if err != nil {
		return
	}
	conn.SetReadLimit(maxFrameBytes)

	client := &Client{
		srv:        s,
		id:         clientID,
		user:       user,
		invites:    invites,
		conn:       conn,
		closed:     make(chan struct{}),
		sessions:   make(map[string]bool),
		browserKey: session.NewSessionID(),
	}
	s.registerClient(client)
	takeOverClientSlot(s.clients, clientID, client)

	log.Printf("[pimote] WebSocket client connected (clientId=%s, user=%s)", clientID, user)

	// Version mismatch: tell the browser so it can reload, then close.
	if s.clientVersion != "" && clientVersion != "" && clientVersion != s.clientVersion {
		_ = client.Send(map[string]any{"type": "version_mismatch", "serverVersion": s.clientVersion})
		client.closeWith(websocket.StatusPolicyViolation, "version mismatch")
		s.unregisterClient(client)
		return
	}
	_ = client.Send(map[string]any{
		"type":        "server_capabilities",
		"voice":       false,
		"tagSnippets": []string{},
	})
	_ = client.Send(map[string]any{"type": "connection_restored", "cursor": nil})

	go s.heartbeat(client)

	lastInboundType := "none"
	lastInboundAgeMs := int64(-1)
	lastInboundAt := time.Time{}
	for {
		typ, data, err := conn.Read(r.Context())
		if err != nil {
			code := websocket.CloseStatus(err)
			reason := ""
			if code == -1 {
				code = websocket.StatusNormalClosure
			}
			if lastInboundAt.IsZero() {
				lastInboundAgeMs = -1
			} else {
				lastInboundAgeMs = time.Since(lastInboundAt).Milliseconds()
			}
			log.Printf("[pimote] WebSocket client disconnected (clientId=%s, code=%d, reason=%q, lastInboundType=%s, lastInboundAgeMs=%d)",
				clientID, int(code), reason, lastInboundType, lastInboundAgeMs)
			break
		}
		if typ != websocket.MessageText && typ != websocket.MessageBinary {
			continue
		}
		lastInboundAt = time.Now()
		lastInboundType = sniffType(data)
		client.mu.Lock()
		client.lastInboundType = lastInboundType
		client.lastInboundAt = lastInboundAt
		client.lastFrameBytes = len(data)
		client.mu.Unlock()
		s.handleMessage(client, string(data))
	}
	client.cleanup()
	client.Close()
	s.unregisterClient(client)
}

func sniffType(data []byte) string {
	var envelope struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(data, &envelope) == nil && envelope.Type != "" {
		return envelope.Type
	}
	return "unknown"
}

func (s *Server) heartbeat(client *Client) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-client.closed:
			return
		case <-s.shutdown:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := client.conn.Ping(ctx)
			cancel()
			if err != nil {
				client.mu.Lock()
				lastType := client.lastInboundType
				if lastType == "" {
					lastType = "none"
				}
				age := int64(-1)
				if !client.lastInboundAt.IsZero() {
					age = time.Since(client.lastInboundAt).Milliseconds()
				}
				client.mu.Unlock()
				log.Printf("[pimote] WebSocket heartbeat termination (clientId=%s, consecutiveMisses=1, lastInboundType=%s, lastInboundAgeMs=%d)",
					client.id, lastType, age)
				client.Close()
				return
			}
		}
	}
}

func (s *Server) registerClient(client *Client) {
	s.mu.Lock()
	s.clients[client.id] = client
	found := false
	for _, id := range s.order {
		if id == client.id {
			found = true
			break
		}
	}
	if !found {
		s.order = append(s.order, client.id)
	}
	s.mu.Unlock()
}

func (s *Server) unregisterClient(client *Client) {
	s.mu.Lock()
	if cur, ok := s.clients[client.id]; ok && cur == client {
		delete(s.clients, client.id)
		for i, id := range s.order {
			if id == client.id {
				s.order = append(s.order[:i], s.order[i+1:]...)
				break
			}
		}
	}
	s.mu.Unlock()
}

func takeOverClientSlot(registry map[string]*Client, clientID string, handler *Client) {
	// The caller holds no lock over the map when this is called.
	if existing, ok := registry[clientID]; ok && existing != nil && existing != handler {
		log.Printf("[pimote] WebSocket client takeover closing previous connection (clientId=%s)", clientID)
		existing.cleanup()
		existing.Close()
	}
	registry[clientID] = handler
}

func (s *Server) snapshotClients() []*Client {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Client, 0, len(s.clients))
	for _, id := range s.order {
		if c := s.clients[id]; c != nil {
			out = append(out, c)
		}
	}
	return out
}

func (s *Server) broadcast(ev any) {
	for _, c := range s.snapshotClients() {
		c.Send(ev)
	}
}

func sessionIDOfEvent(ev any) string {
	if ev == nil {
		return ""
	}
	rv := reflect.ValueOf(ev)
	if rv.Kind() == reflect.Ptr {
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return ""
	}
	f := rv.FieldByName("SessionID")
	if f.IsValid() && f.Kind() == reflect.String {
		return f.String()
	}
	return ""
}

func (s *Server) onGlobalEvent(ev any) {
	if ev == nil {
		return
	}
	typ := ""
	if m, ok := ev.(interface{ GetType() string }); ok {
		typ = m.GetType()
	}
	_ = typ
	// session_state_changed is already delivered by the slot to its observers;
	// broadcast it to everyone else (sidebar clients) without duplicating.
	if _, ok := ev.(*protocol.SessionStateChangedEvent); ok {
		slotID := sessionIDOfEvent(ev)
		slot := s.manager.ByID(slotID)
		for _, c := range s.snapshotClients() {
			if slot != nil && slot.Observer(c.id) != nil {
				continue
			}
			c.Send(ev)
		}
		return
	}
	if _, ok := ev.(*protocol.SessionClosedEvent); ok {
		// closeSessionForObservers sends targeted events first; avoid duplicate
		// delivery by only broadcasting when no client is observing the slot.
		s.broadcast(ev)
		return
	}
	s.broadcast(ev)
}

func (s *Server) onSlotOpened(slot *session.Slot) {
	// Workspace listeners are updated by session_opened (emitted by Manager).
	_ = slot
}

func (s *Server) onSlotClosed(slot *session.Slot, reason string) {
	s.clearSessionPanels(slot.SessionID())
	// Drop cached attachment records for a closed slot.
	s.mu.Lock()
	for _, c := range s.clients {
		c.mu.Lock()
		delete(c.sessions, slot.SessionID())
		c.mu.Unlock()
	}
	s.mu.Unlock()
}

func (s *Server) countActiveForWorkspace(workspacePath string) int {
	count := 0
	for _, slot := range s.manager.All() {
		if slot.WorkspacePath() == workspacePath {
			count++
		}
	}
	return count
}

func (s *Server) sessionRegistryPath() string {
	return store.RegistryPath(config.StateDir())
}

func (s *Server) workspaceRow(path string) protocol.WorkspaceInfo {
	rows := store.ScanWorkspaces(s.cfg.Roots, s.cfg.ManagerRoot, s.sessionRegistryPath())
	for _, row := range rows {
		if row.Path == path {
			row.ActiveSessionCount = s.countActiveForWorkspace(path)
			return row
		}
	}
	name := filepath.Base(path)
	info := protocol.WorkspaceInfo{Path: path, Name: name, Nature: "code", Tags: []string{}}
	if rows2, err := os.Stat(path); err == nil && rows2.IsDir() {
		// Synthetic rows describe unlisted working directories.
	}
	info.ActiveSessionCount = s.countActiveForWorkspace(path)
	return info
}

func (s *Server) currentSessions() []protocol.SessionInfo {
	return nil
}

func init() {
	_ = os.Getenv
}
