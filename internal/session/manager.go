package session

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"pimote/internal/config"
	"pimote/internal/images"
	"pimote/internal/mapping"
	"pimote/internal/pi"
	"pimote/internal/store"
)

// Hooks lets the WebSocket server observe session lifecycle changes.
type Hooks struct {
	Emit     func(any)
	OnOpened func(*Slot)
	OnClosed func(*Slot, string)
}

// OpenOptions controls how a session slot is started.
type OpenOptions struct {
	SessionFile string
	DraftID     string
	SessionID   string
}

// OpenResult is returned by OpenSession.
type OpenResult struct {
	Slot         *Slot
	Existed      bool
	SelectedText *string
}

// Manager owns live pi RPC slots and provides lookup and operation locking.
type Manager struct {
	cfg      *config.Config
	img      *images.Registry
	bridge   string
	Mapper   *mapping.Mapper
	mapper   *mapping.Mapper
	storeRef *store.Store

	envMu sync.RWMutex
	env   []string

	hooksMu sync.RWMutex
	hooks   Hooks

	mu       sync.Mutex
	slots    map[string]*Slot
	byFile   map[string]*Slot
	openMu   sync.Mutex
	opLockMu sync.Mutex
	opLocks  map[string]chan struct{}
	shutdown bool
	closed   chan struct{}
}

// NewManager creates a session manager for the given configuration.
func NewManager(cfg *config.Config, img *images.Registry) *Manager {
	if cfg == nil {
		cfg = config.Defaults().Normalize()
	}
	if img == nil {
		img = images.NewRegistry("")
	}
	bridge, _ := EnsureBridgeExtension(config.StateDir())
	mapper := mapping.New(img)
	return &Manager{
		cfg:      cfg,
		img:      img,
		bridge:   bridge,
		Mapper:   mapper,
		mapper:   mapper,
		storeRef: store.New(config.SessionsDir(), config.SessionMetadataPath()),
		slots:    make(map[string]*Slot),
		byFile:   make(map[string]*Slot),
		opLocks:  make(map[string]chan struct{}),
		closed:   make(chan struct{}),
	}
}

// SetHooks installs global lifecycle hooks.
func (m *Manager) SetHooks(h Hooks) {
	m.hooksMu.Lock()
	m.hooks = h
	m.hooksMu.Unlock()
}

func (m *Manager) emit(ev any) {
	m.hooksMu.RLock()
	h := m.hooks
	m.hooksMu.RUnlock()
	if h.Emit != nil {
		h.Emit(ev)
	}
}

// SetEnv installs extra environment variables passed to newly started pi
// processes.
func (m *Manager) SetEnv(env []string) {
	m.envMu.Lock()
	m.env = append([]string(nil), env...)
	m.envMu.Unlock()
}

func (m *Manager) piEnv() []string {
	m.envMu.RLock()
	defer m.envMu.RUnlock()
	if len(m.env) == 0 {
		return nil
	}
	return append([]string(nil), m.env...)
}

// Config returns the server configuration.
func (m *Manager) Config() *config.Config { return m.cfg }

// Images returns the content-addressed image registry.
func (m *Manager) Images() *images.Registry { return m.img }

// Store returns the session store used for listings.
func (m *Manager) Store() *store.Store { return m.storeRef }

func absSessionPath(path string) string {
	if abs, err := filepath.Abs(path); err == nil {
		return filepath.Clean(abs)
	}
	return filepath.Clean(path)
}

// ResolveWorkspacePath validates and normalizes a workspace directory.
func ResolveWorkspacePath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("Workspace path is required")
	}
	expanded := config.ExpandHome(path)
	abs, err := filepath.Abs(expanded)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	info, err := os.Stat(abs)
	if err != nil || !info.IsDir() {
		return "", errors.New("The working directory does not exist or is not a directory.")
	}
	return abs, nil
}

// OpenSession starts (or attaches to) a live pi RPC session.
func (m *Manager) OpenSession(ctx context.Context, workspacePath string, opts OpenOptions) (*OpenResult, error) {
	ws := strings.TrimSpace(workspacePath)
	file := ""
	if strings.TrimSpace(opts.SessionFile) != "" {
		file = absSessionPath(config.ExpandHome(opts.SessionFile))
	}
	if ws == "" && file != "" {
		if header, _, err := LoadSessionFile(file); err == nil {
			if cwd, _ := header["cwd"].(string); cwd != "" {
				ws = cwd
			}
		}
	}
	// Existing session files may be open in the manager already.
	m.openMu.Lock()
	defer m.openMu.Unlock()

	m.mu.Lock()
	if file != "" {
		if slot, ok := m.byFile[file]; ok {
			m.mu.Unlock()
			return &OpenResult{Slot: slot, Existed: true}, nil
		}
	}
	if opts.DraftID != "" || opts.SessionID != "" {
		id := opts.DraftID
		if id == "" {
			id = opts.SessionID
		}
		if slot, ok := m.slots[id]; ok {
			m.mu.Unlock()
			return &OpenResult{Slot: slot, Existed: true}, nil
		}
	}
	m.mu.Unlock()

	resolvedWS, err := ResolveWorkspacePath(ws)
	if err != nil {
		return nil, err
	}
	ws = resolvedWS

	bin, err := m.cfg.ResolvePiBinary()
	if err != nil {
		return nil, err
	}

	args := make([]string, 0, 6)
	if m.bridge != "" {
		args = append(args, "-e", m.bridge)
	}
	existed := false
	sessionID := ""
	if file != "" {
		existed = true
		if _, err := os.Stat(file); err != nil {
			return nil, fmt.Errorf("Session file not found: %s", file)
		}
		args = append(args, "--session", file)
	} else {
		sessionID = opts.DraftID
		if sessionID == "" {
			sessionID = opts.SessionID
		}
		if sessionID == "" {
			sessionID = NewSessionID()
		}
		args = append(args, "--session-id", sessionID)
	}

	slot := newSlot(m, ws, file, sessionID)
	var client *pi.Client
	client, err = pi.Start(pi.Options{
		Binary: bin,
		Args:   args,
		Dir:    ws,
		Env:    m.piEnv(),
		OnEvent: func(record map[string]any) {
			slot.handlePiEvent(record)
		},
		OnExit: func(err error) {
			slot.handleExit(err)
		},
	})
	if err != nil {
		return nil, err
	}
	slot.client = client
	if err := slot.initialize(ctx); err != nil {
		_ = client.Shutdown(context.Background())
		return nil, err
	}
	if slot.SessionID() == "" {
		slot.setIdentity(firstNonEmpty(slot.SessionID(), sessionID), slot.SessionFile())
	}
	if file == "" {
		if sf := slot.SessionFile(); sf != "" {
			file = absSessionPath(sf)
		}
	}
	if err := m.registerSlot(slot, file); err != nil {
		_ = client.Shutdown(context.Background())
		return nil, err
	}
	m.hooksMu.RLock()
	onOpened := m.hooks.OnOpened
	m.hooksMu.RUnlock()
	if onOpened != nil {
		onOpened(slot)
	}
	return &OpenResult{Slot: slot, Existed: existed}, nil
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (m *Manager) registerSlot(s *Slot, file string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shutdown {
		return errors.New("session manager is shutting down")
	}
	id := s.SessionID()
	if id != "" {
		if existing, ok := m.slots[id]; ok && existing != s {
			return fmt.Errorf("session %s is already open", id)
		}
		m.slots[id] = s
	}
	if file == "" {
		file = s.SessionFile()
	}
	if file != "" {
		file = absSessionPath(file)
		if existing, ok := m.byFile[file]; ok && existing != s {
			// Another slot owns this file; keep the earliest but still allow ID lookup.
		} else {
			m.byFile[file] = s
		}
	}
	return nil
}

func (m *Manager) rotateSlot(s *Slot, oldID, newID, file string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if oldID != "" {
		if cur, ok := m.slots[oldID]; ok && cur == s {
			delete(m.slots, oldID)
		}
	}
	if newID != "" {
		m.slots[newID] = s
	}
	for path, cur := range m.byFile {
		if cur == s && path != absSessionPath(file) {
			delete(m.byFile, path)
		}
	}
	if file != "" {
		m.byFile[absSessionPath(file)] = s
	}
}

func (m *Manager) unregisterSlot(s *Slot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, cur := range m.slots {
		if cur == s {
			delete(m.slots, id)
		}
	}
	for path, cur := range m.byFile {
		if cur == s {
			delete(m.byFile, path)
		}
	}
}

// ByID returns a live slot by session id.
func (m *Manager) ByID(id string) *Slot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.slots[id]
}

// ByFile returns a live slot by session file path.
func (m *Manager) ByFile(path string) *Slot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.byFile[absSessionPath(path)]
}

// Get is an alias for ByID.
func (m *Manager) Get(id string) *Slot { return m.ByID(id) }

// All returns all live slots.
func (m *Manager) All() []*Slot {
	m.mu.Lock()
	seen := map[*Slot]bool{}
	out := make([]*Slot, 0, len(m.slots))
	for _, s := range m.slots {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].SessionID() < out[j].SessionID() })
	return out
}

// CloseSession stops a live session identified by id or session file.
func (m *Manager) CloseSession(ctx context.Context, idOrFile string) error {
	slot := m.ByID(idOrFile)
	if slot == nil {
		slot = m.ByFile(idOrFile)
	}
	if slot == nil {
		return errors.New("Session is not open")
	}
	return slot.Close(ctx)
}

// CloseAll shuts down every live session.
func (m *Manager) CloseAll(ctx context.Context) {
	m.mu.Lock()
	slots := m.All()
	m.shutdown = true
	m.mu.Unlock()
	var wg sync.WaitGroup
	for _, s := range slots {
		wg.Add(1)
		go func(s *Slot) { defer wg.Done(); _ = s.Close(ctx) }(s)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// WaitShutdown waits until CloseAll has been called.
func (m *Manager) WaitShutdown() { <-m.closed }

func (m *Manager) lockFor(key string) chan struct{} {
	m.opLockMu.Lock()
	defer m.opLockMu.Unlock()
	if key == "" {
		key = "__global__"
	}
	ch, ok := m.opLocks[key]
	if !ok {
		ch = make(chan struct{}, 1)
		m.opLocks[key] = ch
	}
	return ch
}

// WithOperation serializes operations on a session slot.
func (m *Manager) WithOperation(ctx context.Context, sessionID string, fn func() error) error {
	ch := m.lockFor(sessionID)
	select {
	case ch <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-ch }()
	return fn()
}

// EnsureWorkspaceDir makes sure a workspace directory exists.
func EnsureWorkspaceDir(path string) (string, error) { return ResolveWorkspacePath(path) }

// NewEventBuffer creates a replay buffer wired to this manager's mapper.
func (m *Manager) NewEventBuffer(capacity int) *EventBuffer {
	if capacity <= 0 {
		capacity = m.cfg.BufferSize
	}
	return NewEventBuffer(capacity, m.Mapper, HiddenCustomEntries, nil, nil)
}

// Shutdown is an alias for CloseAll.
func (m *Manager) Shutdown(ctx context.Context) { m.CloseAll(ctx) }

// TouchActivity is a no-op placeholder for idle tracking.
func (m *Manager) TouchActivity() {}
