package server

import (
	"bytes"
	"embed"
	"encoding/json"
	"html"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"strings"
)

// embeddedStatic carries the prebuilt Pimote web client so the server works
// out of the box without requiring PIMOTE_STATIC_DIR.
//
//go:embed all:webdist
var embeddedStatic embed.FS

// staticRoot returns the filesystem that serves the web client. When
// PIMOTE_STATIC_DIR is set it overrides the embedded build.
func staticRoot() fs.FS {
	if dir := strings.TrimSpace(os.Getenv("PIMOTE_STATIC_DIR")); dir != "" {
		return os.DirFS(dir)
	}
	sub, err := fs.Sub(embeddedStatic, "webdist")
	if err != nil {
		return nil
	}
	return sub
}

// clientBuildVersion reads the version baked into the served client build
// (_app/version.json). It returns "" when no version file is available, in
// which case the WebSocket version check is skipped.
func clientBuildVersion() string {
	root := staticRoot()
	if root == nil {
		return ""
	}
	data, err := fs.ReadFile(root, "_app/version.json")
	if err != nil {
		return ""
	}
	var doc struct {
		Version string `json:"version"`
	}
	if json.Unmarshal(data, &doc) != nil {
		return ""
	}
	return strings.TrimSpace(doc.Version)
}

func serveStatic(w http.ResponseWriter, r *http.Request, s *Server) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	root := staticRoot()
	if root == nil {
		return false
	}
	clean := path.Clean("/" + r.URL.Path)
	name := strings.TrimPrefix(clean, "/")
	if name == "" {
		name = "index.html"
	}
	if serveStaticFile(w, r, root, name, s) {
		return true
	}
	// SPA fallback: serve index.html for unmatched client-side routes.
	return serveStaticFile(w, r, root, "index.html", s)
}

func serveStaticFile(w http.ResponseWriter, r *http.Request, root fs.FS, name string, s *Server) bool {
	if !fs.ValidPath(name) {
		return false
	}
	f, err := root.Open(name)
	if err != nil {
		return false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.IsDir() {
		return false
	}

	switch {
	case name == "index.html" || path.Ext(name) == ".html":
		w.Header().Set("Cache-Control", "no-store")
	case name == "sw.js" || name == "pwa/manifest.json":
		w.Header().Set("Cache-Control", "no-store")
	case strings.HasPrefix(name, "_app/immutable/"):
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	}

	if name == "index.html" || name == "pwa/manifest.json" {
		data, err := io.ReadAll(f)
		if err != nil {
			return false
		}
		body := applyBranding(string(data), name, s.cfg.AppName)
		http.ServeContent(w, r, name, info.ModTime(), bytes.NewReader([]byte(body)))
		return true
	}
	if rs, ok := f.(io.ReadSeeker); ok {
		http.ServeContent(w, r, name, info.ModTime(), rs)
		return true
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return false
	}
	http.ServeContent(w, r, name, info.ModTime(), bytes.NewReader(data))
	return true
}

// applyBranding rewrites the HTML shell and PWA manifest to the configured
// application name, mirroring the upstream server.
func applyBranding(content, name, appName string) string {
	appName = strings.TrimSpace(appName)
	if appName == "" || appName == "Pimote" {
		return content
	}
	if name == "pwa/manifest.json" {
		var doc map[string]any
		if json.Unmarshal([]byte(content), &doc) == nil {
			doc["name"] = appName
			doc["short_name"] = appName
			if out, err := json.MarshalIndent(doc, "", "  "); err == nil {
				return string(out) + "\n"
			}
		}
		return content
	}
	escaped := html.EscapeString(appName)
	content = strings.ReplaceAll(content, `content="Pimote"`, `content="`+escaped+`"`)
	content = strings.ReplaceAll(content, `<title>Pimote</title>`, `<title>`+escaped+`</title>`)
	return content
}

func writeJSON(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}
