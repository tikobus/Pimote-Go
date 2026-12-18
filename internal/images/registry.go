// Package images implements Pimote's content-addressed transcript image store.
package images

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"pimote/internal/config"
	"pimote/internal/protocol"
)

const (
	MaxMemoryBytes = 64 * 1024 * 1024
	MaxDiskBytes   = 1024 * 1024 * 1024
	MaxImageBytes  = protocol.MaxImageBase64Length * 3 / 4
	pruneDelay     = 5 * time.Second
)

var (
	imageMimePattern = regexp.MustCompile(`(?i)^image/[a-z0-9.+-]+$`)
	imageRefPattern  = regexp.MustCompile(`^/i/([a-f0-9]{64})$`)
	dataURLPattern   = regexp.MustCompile(`(?i)^data:(image/[^;,]+);base64,([A-Za-z0-9+/]+={0,2})$`)
)

// Image is one registered binary image.
type Image struct {
	MimeType string
	Buffer   []byte
}

// ImageInput is a Pi prompt image payload.
type ImageInput struct {
	Type     string `json:"type"`
	Data     string `json:"data"`
	MimeType string `json:"mimeType"`
}

type lruEntry struct {
	hex string
	img Image
}

// Registry stores images in memory with an on-disk content-addressed cache.
type Registry struct {
	mu         sync.Mutex
	cacheDir   string
	images     map[string]*list.Element
	lru        *list.List
	bytes      int
	persisted  map[string]bool
	pending    map[string]chan struct{}
	pruneOnce  sync.Once
	pruneTimer *time.Timer
	pruneMu    sync.Mutex
}

// DefaultCacheDir matches Pimote's image cache directory.
func DefaultCacheDir() string {
	base := os.Getenv("XDG_CACHE_HOME")
	if base == "" {
		base = filepath.Join(config.HomeDir(), ".cache")
	}
	return filepath.Join(base, "pimote", "images")
}

// NewRegistry creates a registry backed by cacheDir (default when empty).
func NewRegistry(cacheDir string) *Registry {
	if cacheDir == "" {
		cacheDir = DefaultCacheDir()
	}
	return &Registry{
		cacheDir:  cacheDir,
		images:    map[string]*list.Element{},
		lru:       list.New(),
		persisted: map[string]bool{},
		pending:   map[string]chan struct{}{},
	}
}

// Register hashes and stores bytes, returning the content URL.
func (r *Registry) Register(mimeType string, data []byte) (string, bool) {
	normalized := strings.ToLower(mimeType)
	if !imageMimePattern.MatchString(normalized) || len(data) == 0 || len(data) > MaxImageBytes {
		return "", false
	}
	h := sha256.New()
	h.Write([]byte(normalized))
	h.Write([]byte{0})
	h.Write(data)
	hexID := hex.EncodeToString(h.Sum(nil))

	r.mu.Lock()
	existing, ok := r.images[hexID]
	if ok {
		r.lru.MoveToFront(existing)
	} else {
		img := Image{MimeType: normalized, Buffer: append([]byte(nil), data...)}
		el := r.lru.PushFront(&lruEntry{hex: hexID, img: img})
		r.images[hexID] = el
		r.bytes += len(img.Buffer)
		r.evictOverflowLocked()
		ok = true
	}
	_ = existing
	needPersist := !r.persisted[hexID]
	if needPersist {
		if _, busy := r.pending[hexID]; !busy {
			r.pending[hexID] = make(chan struct{})
			img := r.images[hexID].Value.(*lruEntry).img
			go r.persistAsync(hexID, img)
		}
	}
	r.mu.Unlock()
	return "/i/" + hexID, true
}

// RegisterDataURL registers a base64 image data URL.
func (r *Registry) RegisterDataURL(dataURL string) (string, bool) {
	m := dataURLPattern.FindStringSubmatch(dataURL)
	if m == nil || len(m[2]) > protocol.MaxImageBase64Length {
		return "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(m[2])
	if err != nil {
		return "", false
	}
	return r.Register(m[1], decoded)
}

func (r *Registry) evictOverflowLocked() {
	for r.bytes > MaxMemoryBytes && r.lru.Len() > 0 {
		back := r.lru.Back()
		if back == nil {
			break
		}
		entry := back.Value.(*lruEntry)
		r.bytes -= len(entry.img.Buffer)
		r.lru.Remove(back)
		delete(r.images, entry.hex)
		delete(r.persisted, entry.hex)
	}
}

func (r *Registry) touchLocked(hexID string, el *list.Element) {
	r.lru.MoveToFront(el)
}

func (r *Registry) paths(hexID string) (string, string) {
	return filepath.Join(r.cacheDir, hexID+".bin"), filepath.Join(r.cacheDir, hexID+".mime")
}

func (r *Registry) persistAsync(hexID string, img Image) {
	done := func() {
		r.mu.Lock()
		if ch, ok := r.pending[hexID]; ok {
			close(ch)
			delete(r.pending, hexID)
		}
		r.mu.Unlock()
	}
	defer done()
	if err := r.writeToDisk(hexID, img); err == nil {
		r.mu.Lock()
		r.persisted[hexID] = true
		r.mu.Unlock()
		r.schedulePrune()
	}
}

func (r *Registry) writeToDisk(hexID string, img Image) error {
	if err := os.MkdirAll(r.cacheDir, 0o700); err != nil {
		return err
	}
	binPath, mimePath := r.paths(hexID)
	suffix := time.Now().UnixNano()
	tmpBin := binPath + "." + hexID[:8] + "." + itoa(suffix) + ".tmp"
	tmpMime := mimePath + "." + hexID[:8] + "." + itoa(suffix) + ".tmp"
	if err := os.WriteFile(tmpBin, img.Buffer, 0o600); err != nil {
		return err
	}
	defer os.Remove(tmpBin)
	if err := os.WriteFile(tmpMime, []byte(img.MimeType), 0o600); err != nil {
		return err
	}
	defer os.Remove(tmpMime)
	if err := os.Rename(tmpBin, binPath); err != nil {
		return err
	}
	return os.Rename(tmpMime, mimePath)
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

func (r *Registry) schedulePrune() {
	r.pruneMu.Lock()
	defer r.pruneMu.Unlock()
	if r.pruneTimer != nil {
		return
	}
	r.pruneTimer = time.AfterFunc(pruneDelay, func() {
		r.pruneMu.Lock()
		r.pruneTimer = nil
		r.pruneMu.Unlock()
		r.PruneDisk()
	})
}

// PruneDisk removes oldest cached images beyond the disk budget.
func (r *Registry) PruneDisk() {
	type candidate struct {
		hex     string
		bytes   int64
		modTime time.Time
	}
	entries, err := os.ReadDir(r.cacheDir)
	if err != nil {
		return
	}
	var candidates []candidate
	var total int64
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".bin") || len(name) != 68 {
			continue
		}
		hexID := strings.TrimSuffix(name, ".bin")
		if !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(hexID) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		candidates = append(candidates, candidate{hex: hexID, bytes: info.Size(), modTime: info.ModTime()})
		total += info.Size()
	}
	if total <= MaxDiskBytes {
		return
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].modTime.Before(candidates[j].modTime) })
	for _, c := range candidates {
		if total <= MaxDiskBytes {
			break
		}
		binPath, mimePath := r.paths(c.hex)
		_ = os.Remove(binPath)
		_ = os.Remove(mimePath)
		total -= c.bytes
		r.mu.Lock()
		if el, ok := r.images[c.hex]; ok {
			entry := el.Value.(*lruEntry)
			r.bytes -= len(entry.img.Buffer)
			r.lru.Remove(el)
			delete(r.images, c.hex)
		}
		delete(r.persisted, c.hex)
		r.mu.Unlock()
	}
}

// Get returns an image by hash, loading it from disk when evicted.
func (r *Registry) Get(hexID string) (*Image, bool) {
	if !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(hexID) {
		return nil, false
	}
	for {
		r.mu.Lock()
		if el, ok := r.images[hexID]; ok {
			r.touchLocked(hexID, el)
			img := el.Value.(*lruEntry).img
			r.mu.Unlock()
			return &img, true
		}
		wait, busy := r.pending[hexID]
		r.mu.Unlock()
		if busy {
			<-wait
			continue
		}
		break
	}
	binPath, mimePath := r.paths(hexID)
	data, err := os.ReadFile(binPath)
	if err != nil || len(data) == 0 || len(data) > MaxImageBytes {
		return nil, false
	}
	mimeRaw, err := os.ReadFile(mimePath)
	if err != nil {
		return nil, false
	}
	mimeType := strings.TrimSpace(string(mimeRaw))
	if !imageMimePattern.MatchString(mimeType) {
		return nil, false
	}
	img := Image{MimeType: strings.ToLower(mimeType), Buffer: data}
	r.mu.Lock()
	if existing, ok := r.images[hexID]; ok {
		r.touchLocked(hexID, existing)
		got := existing.Value.(*lruEntry).img
		r.mu.Unlock()
		return &got, true
	}
	el := r.lru.PushFront(&lruEntry{hex: hexID, img: img})
	r.images[hexID] = el
	r.bytes += len(data)
	r.persisted[hexID] = true
	r.evictOverflowLocked()
	r.mu.Unlock()
	now := time.Now()
	_ = os.Chtimes(binPath, now, now)
	return &img, true
}

// PersistRef ensures an uploaded image URL is durable before dispatch.
func (r *Registry) PersistRef(url string) bool {
	m := imageRefPattern.FindStringSubmatch(url)
	if m == nil {
		return false
	}
	hexID := m[1]
	r.mu.Lock()
	el, ok := r.images[hexID]
	var img Image
	if ok {
		img = el.Value.(*lruEntry).img
	}
	r.mu.Unlock()
	if !ok {
		got, found := r.Get(hexID)
		if !found {
			return false
		}
		img = *got
	}
	if err := r.writeToDisk(hexID, img); err != nil {
		return false
	}
	r.mu.Lock()
	r.persisted[hexID] = true
	r.mu.Unlock()
	return true
}

var (
	ErrImageUploadExpired = errors.New("image_upload_expired")
	ErrInvalidDataURL     = errors.New("Invalid image data URL")
	ErrImagesTooLarge     = errors.New("Prompt images are too large in total")
)

// ResolveInputs resolves `/i/<hash>` refs and data URLs to Pi image payloads.
func (r *Registry) ResolveInputs(refs []string, maxBase64 int) ([]ImageInput, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if maxBase64 == 0 {
		maxBase64 = protocol.MaxPromptImageBase64Length
	}
	out := make([]ImageInput, 0, len(refs))
	total := 0
	for _, value := range refs {
		var dataB64, mimeType string
		if m := imageRefPattern.FindStringSubmatch(value); m != nil {
			img, ok := r.Get(m[1])
			if !ok {
				return nil, ErrImageUploadExpired
			}
			total += 4 * ((len(img.Buffer) + 2) / 3)
			dataB64 = base64.StdEncoding.EncodeToString(img.Buffer)
			mimeType = img.MimeType
		} else {
			m := dataURLPattern.FindStringSubmatch(value)
			if m == nil || len(m[2]) > protocol.MaxImageBase64Length {
				return nil, ErrInvalidDataURL
			}
			total += len(m[2])
			dataB64 = m[2]
			mimeType = m[1]
		}
		if total > maxBase64 {
			return nil, ErrImagesTooLarge
		}
		out = append(out, ImageInput{Type: "image", Data: dataB64, MimeType: mimeType})
	}
	return out, nil
}

// ParseDataURLBase64 extracts mime + base64 payload from a data URL.
func ParseDataURLBase64(dataURL string) (mimeType, b64 string, ok bool) {
	m := dataURLPattern.FindStringSubmatch(dataURL)
	if m == nil {
		return "", "", false
	}
	return m[1], m[2], true
}

// DecodeBase64 decodes standard base64.
func DecodeBase64(s string) ([]byte, error) {
	return base64.StdEncoding.DecodeString(s)
}

// SniffImageType detects common image formats from bytes.
func SniffImageType(data []byte) string {
	if len(data) >= 8 && bytes.Equal(data[:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}) {
		return "image/png"
	}
	if len(data) >= 3 && data[0] == 0xff && data[1] == 0xd8 && data[2] == 0xff {
		return "image/jpeg"
	}
	if len(data) >= 6 && (string(data[:6]) == "GIF87a" || string(data[:6]) == "GIF89a") {
		return "image/gif"
	}
	if len(data) >= 12 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WEBP" {
		return "image/webp"
	}
	if len(data) >= 12 && string(data[4:8]) == "ftyp" && (string(data[8:12]) == "avif" || string(data[8:12]) == "avis") {
		return "image/avif"
	}
	head := data
	if len(head) > 4096 {
		head = head[:4096]
	}
	trimmed := bytes.TrimSpace(head)
	if bytes.HasPrefix(trimmed, []byte("<?xml")) {
		if idx := bytes.Index(trimmed, []byte("?>")); idx >= 0 {
			trimmed = bytes.TrimSpace(trimmed[idx+2:])
		}
	}
	if bytes.HasPrefix(trimmed, []byte("<svg")) && (len(trimmed) == 4 || trimmed[4] == ' ' || trimmed[4] == '>' || trimmed[4] == '/' || trimmed[4] == '\n' || trimmed[4] == '\t' || trimmed[4] == '\r') {
		return "image/svg+xml"
	}
	return ""
}

// Lookup resolves a content-addressed image path ("/i/<sha256>") from memory
// or the disk cache.
func (r *Registry) Lookup(ref string) (Image, bool) {
	m := imageRefPattern.FindStringSubmatch(ref)
	if m == nil {
		return Image{}, false
	}
	hexID := m[1]
	r.mu.Lock()
	if el, ok := r.images[hexID]; ok {
		r.lru.MoveToFront(el)
		img := el.Value.(*lruEntry).img
		r.mu.Unlock()
		return img, true
	}
	r.mu.Unlock()
	binPath, mimePath := r.paths(hexID)
	data, err := os.ReadFile(binPath)
	if err != nil {
		return Image{}, false
	}
	mime, err := os.ReadFile(mimePath)
	if err != nil {
		return Image{}, false
	}
	img := Image{MimeType: strings.TrimSpace(string(mime)), Buffer: data}
	r.mu.Lock()
	if _, ok := r.images[hexID]; !ok {
		el := r.lru.PushFront(&lruEntry{hex: hexID, img: img})
		r.images[hexID] = el
		r.bytes += len(img.Buffer)
		r.persisted[hexID] = true
		r.evictOverflowLocked()
	}
	r.mu.Unlock()
	return img, true
}

// DecodeDataURL parses a base64 image data URL into mime and bytes.
func DecodeDataURL(dataURL string) (string, []byte, bool) {
	m := dataURLPattern.FindStringSubmatch(dataURL)
	if m == nil || len(m[2]) > protocol.MaxImageBase64Length {
		return "", nil, false
	}
	decoded, err := base64.StdEncoding.DecodeString(m[2])
	if err != nil {
		return "", nil, false
	}
	return m[1], decoded, true
}
