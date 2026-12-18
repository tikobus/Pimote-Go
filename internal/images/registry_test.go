package images

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"
)

func waitPersisted(reg *Registry) {
	for {
		reg.mu.Lock()
		n := len(reg.pending)
		reg.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRegisterAndGet(t *testing.T) {
	reg := NewRegistry(t.TempDir())
	data := []byte("hello-image")
	url, ok := reg.Register("image/png", data)
	if !ok {
		t.Fatalf("Register failed")
	}
	sum := sha256.Sum256(append([]byte("image/png\x00"), data...))
	want := "/i/" + hex.EncodeToString(sum[:])
	if url != want {
		t.Fatalf("url=%q want=%q", url, want)
	}
	waitPersisted(reg)
	img, ok := reg.Get(strings.TrimPrefix(url, "/i/"))
	if !ok || string(img.Buffer) != string(data) || img.MimeType != "image/png" {
		t.Fatalf("Get mismatch: %+v ok=%v", img, ok)
	}
}

func TestRegisterDataURLAndResolve(t *testing.T) {
	reg := NewRegistry(t.TempDir())
	url, ok := reg.RegisterDataURL("data:image/png;base64,aGVsbG8=")
	if !ok || !strings.HasPrefix(url, "/i/") {
		t.Fatalf("RegisterDataURL failed: %q %v", url, ok)
	}
	waitPersisted(reg)
	inputs, err := reg.ResolveInputs([]string{url}, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 1 || inputs[0].MimeType != "image/png" || inputs[0].Data != "aGVsbG8=" || inputs[0].Type != "image" {
		t.Fatalf("unexpected inputs: %+v", inputs)
	}
}

func TestSniffImageType(t *testing.T) {
	if SniffImageType([]byte("\x89PNG\r\n\x1a\n")) != "image/png" {
		t.Fatalf("png sniff failed")
	}
	if SniffImageType([]byte("not an image")) != "" {
		t.Fatalf("expected unknown")
	}
}
