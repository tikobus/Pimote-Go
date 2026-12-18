package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

type browserWSClient struct {
	conn        *websocket.Conn
	ctx         context.Context
	cancel      context.CancelFunc
	writeMu     sync.Mutex
	closed      atomic.Bool
	closeOnce   sync.Once
	lastInbound atomic.Int64
}

func (b *browserWSClient) send(payload any) bool {
	if b.closed.Load() {
		return false
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return false
	}
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	if b.closed.Load() {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := b.conn.Write(ctx, websocket.MessageText, data); err != nil {
		b.closed.Store(true)
		b.cancel()
		_ = b.conn.CloseNow()
		return false
	}
	return true
}

func (b *browserWSClient) terminate() {
	b.closed.Store(true)
	b.cancel()
	_ = b.conn.CloseNow()
}

func (b *browserWSClient) closeWith(code websocket.StatusCode) {
	b.closeOnce.Do(func() {
		b.closed.Store(true)
		b.cancel()
		go func() {
			_ = b.conn.Close(code, "")
		}()
	})
}

type browserBridgeState struct {
	target  string
	tabs    map[string]bool
	busy    bool
	picking bool
	cdpUrl  string
	pending map[string]any
}

type browserBridge struct {
	bc        *browserWSClient
	ctx       context.Context
	namespace string
	name      string
	preview   bool

	streamMu    sync.RWMutex
	stream      *websocket.Conn
	streamReady atomic.Bool
	streamWrite sync.Mutex

	stateMu sync.Mutex
	state   browserBridgeState
}

func serveBrowserSocket(conn *websocket.Conn, namespace, name string, preview bool, check func() bool) {
	ctx, cancel := context.WithCancel(context.Background())
	bc := &browserWSClient{conn: conn, ctx: ctx, cancel: cancel}
	defer bc.closeWith(websocket.StatusNormalClosure)
	go bc.heartbeatLoop()
	if check != nil {
		go func() {
			ticker := time.NewTicker(2 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if !check() {
						bc.terminate()
						return
					}
				}
			}
		}()
	}

	br := &browserBridge{
		bc:        bc,
		ctx:       ctx,
		namespace: namespace,
		name:      name,
		preview:   preview,
		state:     browserBridgeState{tabs: map[string]bool{}},
	}

	go br.clientReadLoop()

	code, err := br.connect()
	if err != nil || code != 0 {
		if !bc.closed.Load() {
			if code != 0 {
				bc.closeWith(code)
			} else {
				bc.closeWith(websocket.StatusInternalError)
			}
		}
		return
	}
	go br.streamReadLoop()
	<-ctx.Done()
	br.closeStream()
}

func (b *browserWSClient) heartbeatLoop() {
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	missed := 0
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			before := b.lastInbound.Load()
			pingCtx, cancel := context.WithTimeout(b.ctx, 5*time.Second)
			err := b.conn.Ping(pingCtx)
			cancel()
			if b.ctx.Err() != nil {
				return
			}
			if err == nil || b.lastInbound.Load() > before {
				missed = 0
				continue
			}
			missed++
			if missed >= 2 {
				b.terminate()
				return
			}
		}
	}
}

func (br *browserBridge) closeStream() {
	br.streamMu.RLock()
	stream := br.stream
	br.streamMu.RUnlock()
	if stream != nil {
		_ = stream.CloseNow()
	}
}

func (br *browserBridge) cli(ctx context.Context, args ...string) (map[string]any, error) {
	callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	fullArgs := append([]string{"--session", br.name, "--json"}, args...)
	cmd := exec.CommandContext(callCtx, "agent-browser", fullArgs...)
	cmd.Env = withBrowserEnv(os.Environ(), br.namespace)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, err
	}
	data, ok := cleanCliResponse(stdout.Bytes())
	if !ok {
		return nil, errors.New("Browser unavailable")
	}
	return data, nil
}

func (br *browserBridge) connect() (websocket.StatusCode, error) {
	if br.ctx.Err() != nil {
		return 0, br.ctx.Err()
	}
	names, err := listBrowsers(br.namespace)
	if err != nil {
		return 0, err
	}
	found := false
	for _, name := range names {
		if name == br.name {
			found = true
			break
		}
	}
	if !found {
		return websocket.StatusPolicyViolation, nil
	}
	data, err := br.cli(br.ctx, "stream", "status")
	if err != nil {
		return 0, err
	}
	connected, _ := data["connected"].(bool)
	enabled, _ := data["enabled"].(bool)
	portVal, hasPort := data["port"].(float64)
	port := int(portVal)
	if !connected || !enabled || !hasPort || port == 0 {
		return websocket.StatusTryAgainLater, nil
	}
	if br.ctx.Err() != nil {
		return 0, br.ctx.Err()
	}
	streamURL := fmt.Sprintf("ws://127.0.0.1:%d/?pacing=ack", port)
	if br.preview {
		streamURL += "&maxFps=2"
	}
	dialCtx, cancelDial := context.WithTimeout(br.ctx, 3*time.Second)
	conn, _, err := websocket.Dial(dialCtx, streamURL, nil)
	cancelDial()
	if err != nil {
		return 0, err
	}
	conn.SetReadLimit(100 * 1024 * 1024)
	br.streamMu.Lock()
	br.stream = conn
	br.streamMu.Unlock()
	br.streamReady.Store(true)
	go func() {
		<-br.ctx.Done()
		_ = conn.CloseNow()
	}()
	return 0, nil
}

func (br *browserBridge) clientReadLoop() {
	for {
		typ, data, err := br.bc.conn.Read(br.ctx)
		if err != nil {
			if websocket.CloseStatus(err) == websocket.StatusMessageTooBig {
				br.bc.closeWith(websocket.StatusPolicyViolation)
			} else {
				br.bc.closeWith(websocket.StatusNormalClosure)
			}
			return
		}
		br.bc.lastInbound.Store(time.Now().UnixNano())
		if !br.streamReady.Load() {
			continue
		}
		if typ != websocket.MessageText || len(data) > 65_536 {
			br.bc.closeWith(websocket.StatusPolicyViolation)
			return
		}
		parsed, ok := decodeJSON(data)
		if !ok {
			br.bc.closeWith(websocket.StatusInvalidFramePayloadData)
			return
		}
		var req map[string]any
		if br.preview {
			req, ok = cleanPreviewParsed(parsed)
		} else {
			req, ok = cleanViewerParsed(parsed)
		}
		if !ok {
			br.sendError(nil, "Unsupported browser action")
			continue
		}
		br.handleRequest(req)
	}
}

func (br *browserBridge) handleRequest(req map[string]any) {
	typ, _ := req["type"].(string)
	switch typ {
	case "inspect":
		br.startPick(req)
	case "back", "forward", "reload":
		br.act(typ)
	case "viewport":
		width := int(req["width"].(float64))
		height := int(req["height"].(float64))
		br.act("set", "viewport", strconv.Itoa(width), strconv.Itoa(height))
	case "switch_tab":
		tabID := req["tabId"].(string)
		br.stateMu.Lock()
		known := br.state.tabs[tabID]
		br.stateMu.Unlock()
		if !known {
			br.sendError(nil, "Unsupported browser action")
			return
		}
		br.act("tab", tabID)
	case "navigate":
		raw := req["url"].(string)
		u, err := url.Parse(raw)
		if err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.Opaque == "" {
			br.act("open", u.String())
		} else {
			br.sendError(nil, "Unsupported browser action")
		}
	case "config", "ack", "input_mouse", "input_keyboard", "input_touch", "input_insert_text":
		br.forwardToStream(req)
	default:
		br.sendError(nil, "Unsupported browser action")
	}
}

func (br *browserBridge) forwardToStream(req map[string]any) {
	if br.ctx.Err() != nil {
		return
	}
	br.streamMu.RLock()
	stream := br.stream
	br.streamMu.RUnlock()
	if stream == nil {
		return
	}
	data, err := json.Marshal(req)
	if err != nil {
		return
	}
	br.streamWrite.Lock()
	ctx, cancel := context.WithTimeout(br.ctx, 10*time.Second)
	defer cancel()
	err = stream.Write(ctx, websocket.MessageText, data)
	br.streamWrite.Unlock()
	if err != nil {
		if br.ctx.Err() == nil {
			br.bc.closeWith(websocket.StatusInternalError)
		}
	}
}

func (br *browserBridge) act(args ...string) {
	br.stateMu.Lock()
	if br.state.busy {
		br.stateMu.Unlock()
		br.sendError(nil, "Browser is busy")
		return
	}
	br.state.busy = true
	br.stateMu.Unlock()
	go func() {
		_, err := br.cli(br.ctx, args...)
		if err != nil {
			br.sendError(nil, "Browser action failed")
		}
		br.stateMu.Lock()
		br.state.busy = false
		br.stateMu.Unlock()
	}()
}

func (br *browserBridge) sendError(id any, message string) {
	msg := map[string]any{"type": "error", "message": message}
	if id != nil {
		msg["id"] = id
	}
	br.bc.send(msg)
}

func (br *browserBridge) startPick(req map[string]any) {
	br.stateMu.Lock()
	if br.state.picking {
		br.state.pending = req
		br.stateMu.Unlock()
		return
	}
	target := br.state.target
	if target == "" {
		br.stateMu.Unlock()
		br.sendError(req["id"], "Page not ready")
		return
	}
	br.state.picking = true
	br.stateMu.Unlock()
	go br.pickLoop(req, target)
}

func (br *browserBridge) pickLoop(req map[string]any, target string) {
	for {
		br.pickOnce(req, target)
		if br.ctx.Err() != nil {
			br.stateMu.Lock()
			br.state.picking = false
			br.state.pending = nil
			br.stateMu.Unlock()
			return
		}
		br.stateMu.Lock()
		br.state.picking = false
		next := br.state.pending
		br.state.pending = nil
		same := br.state.target == target
		if next == nil || !same {
			br.stateMu.Unlock()
			return
		}
		nextTarget := br.state.target
		if nextTarget == "" {
			br.stateMu.Unlock()
			br.sendError(next["id"], "Page not ready")
			return
		}
		br.state.picking = true
		br.stateMu.Unlock()
		req = next
		target = nextTarget
	}
}

func (br *browserBridge) pickOnce(req map[string]any, target string) {
	id := req["id"]
	x, _ := req["x"].(float64)
	y, _ := req["y"].(float64)

	failed := false
	br.stateMu.Lock()
	cdp := br.state.cdpUrl
	br.stateMu.Unlock()
	if cdp == "" {
		data, err := br.cli(br.ctx, "get", "cdp-url")
		if err != nil {
			failed = true
		} else if value, _ := data["cdpUrl"].(string); value == "" {
			failed = true
		} else {
			cdp = value
			br.stateMu.Lock()
			br.state.cdpUrl = cdp
			br.stateMu.Unlock()
		}
	}
	if !failed && br.ctx.Err() != nil {
		failed = true
	}
	if !failed {
		endpoint, err := pageEndpoint(cdp, target)
		if err != nil {
			failed = true
		} else {
			result, err := inspectPage(br.ctx, endpoint, x, y)
			if err != nil {
				failed = true
			} else {
				br.stateMu.Lock()
				same := br.state.target == target
				br.stateMu.Unlock()
				if same {
					msg := map[string]any{"type": "inspection", "id": id}
					for k, v := range result {
						msg[k] = v
					}
					br.bc.send(msg)
				}
			}
		}
	}
	if failed {
		br.sendError(id, "Could not inspect this page")
	}
}

func (br *browserBridge) streamReadLoop() {
	br.streamMu.RLock()
	stream := br.stream
	br.streamMu.RUnlock()
	if stream == nil {
		br.bc.closeWith(websocket.StatusNormalClosure)
		return
	}
	for {
		_, data, err := stream.Read(br.ctx)
		if err != nil {
			if br.ctx.Err() == nil {
				br.bc.closeWith(websocket.StatusNormalClosure)
			}
			return
		}
		parsed, ok := decodeJSON(data)
		if !ok {
			br.bc.closeWith(websocket.StatusInternalError)
			return
		}
		msg, ok := cleanStreamParsed(parsed)
		if !ok {
			continue
		}
		typ := msg["type"].(string)
		if typ == "status" {
			if connected, _ := msg["connected"].(bool); !connected {
				br.bc.closeWith(websocket.StatusTryAgainLater)
				return
			}
		}
		if typ == "tabs" {
			arr := msg["tabs"].([]any)
			target := ""
			foundActive := false
			tabIDs := map[string]bool{}
			cleaned := make([]any, 0, len(arr))
			for _, item := range arr {
				tm := item.(map[string]any)
				tabID := tm["tabId"].(string)
				tabIDs[tabID] = true
				if active, _ := tm["active"].(bool); active && !foundActive {
					foundActive = true
					if tid, ok := tm["targetId"].(string); ok {
						target = tid
					}
				}
				cleaned = append(cleaned, map[string]any{
					"tabId":  tabID,
					"active": tm["active"],
					"title":  tm["title"],
					"url":    tm["url"],
				})
			}
			br.stateMu.Lock()
			br.state.target = target
			br.state.tabs = tabIDs
			br.stateMu.Unlock()
			br.bc.send(map[string]any{"type": "tabs", "tabs": cleaned})
			continue
		}
		br.bc.send(msg)
	}
}

func (s *Server) handleBrowserWS(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/ws/browser" {
		http.NotFound(w, r)
		return
	}
	q := r.URL.Query()
	sessionID := q.Get("sessionId")
	name := q.Get("name")
	key := r.Header.Get("Sec-WebSocket-Protocol")
	client := s.clientByID(q.Get("clientId"))
	if sessionID == "" || !isBrowserName(name) || !browserSameOrigin(r) || client == nil || !client.canViewBrowser(sessionID, key) {
		w.Header().Set("Connection", "close")
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
		Subprotocols:       []string{key},
	})
	if err != nil {
		return
	}
	conn.SetReadLimit(65_536)
	serveBrowserSocket(conn, browserNamespace(sessionID), name, q.Get("mode") == "preview", func() bool {
		return client.canViewBrowser(sessionID, key)
	})
}

func (s *Server) clientByID(id string) *Client {
	if id == "" {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clients[id]
}

func (c *Client) isCurrentConnection() bool {
	if c == nil || c.srv == nil {
		return false
	}
	if c.srv.clientByID(c.id) != c {
		return false
	}
	select {
	case <-c.closed:
		return false
	default:
		return true
	}
}

func (c *Client) canViewBrowser(sessionID, key string) bool {
	if c == nil || c.srv == nil || key == "" || c.browserKey != key || !c.isCurrentConnection() {
		return false
	}
	slot := c.srv.manager.ByID(sessionID)
	if slot == nil || slot.Closed() || slot.Observer(c.id) == nil {
		return false
	}
	return true
}

func browserSameOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	host := r.Header.Get("Host")
	if host == "" || origin == "" {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return false
	}
	if u.Host == "" {
		return false
	}
	return strings.EqualFold(u.Host, host)
}
