package images

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
)

func replyJSON(w http.ResponseWriter, status int, body any) {
	data, _ := json.Marshal(body)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func readBoundedBody(r *http.Request) ([]byte, bool) {
	if r.ContentLength > MaxImageBytes {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, MaxImageBytes+1))
	if err != nil || len(data) > MaxImageBytes {
		return nil, false
	}
	return data, true
}

func readFileImage(rawURL string) (*Image, bool) {
	if !strings.HasPrefix(rawURL, "file://") {
		return nil, false
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Path == "" {
		return nil, false
	}
	info, err := os.Stat(u.Path)
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 32*1024*1024 {
		return nil, false
	}
	data, err := os.ReadFile(u.Path)
	if err != nil {
		return nil, false
	}
	mimeType := SniffImageType(data)
	if mimeType == "" {
		return nil, false
	}
	return &Image{MimeType: mimeType, Buffer: data}, true
}

// SVGScriptPolicy returns the CSP header for XML-based images.
func SVGScriptPolicy(contentType string) string {
	mimeType := strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
	if strings.HasPrefix(mimeType, "image/") && strings.HasSuffix(mimeType, "+xml") {
		return "script-src 'none'"
	}
	return ""
}

// HandleHTTP serves image upload and retrieval routes. It returns true when
// the request was handled.
func (r *Registry) HandleHTTP(w http.ResponseWriter, req *http.Request) bool {
	pathname := req.URL.Path

	if req.Method == http.MethodPost && pathname == "/api/images" {
		contentType := strings.ToLower(strings.TrimSpace(strings.Split(req.Header.Get("Content-Type"), ";")[0]))
		if !strings.HasPrefix(contentType, "image/") {
			replyJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "image_content_type_required"})
			return true
		}
		body, ok := readBoundedBody(req)
		if !ok {
			replyJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "image_too_large"})
			return true
		}
		imageURL, ok := r.Register(contentType, body)
		if !ok {
			replyJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_image"})
			return true
		}
		if !r.PersistRef(imageURL) {
			replyJSON(w, http.StatusInternalServerError, map[string]string{"error": "image_store_failed"})
			return true
		}
		replyJSON(w, http.StatusCreated, map[string]string{"url": imageURL})
		return true
	}

	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		return false
	}
	fromDisk := pathname == "/api/images/file"
	if !fromDisk && !strings.HasPrefix(pathname, "/i/") {
		return false
	}
	var img *Image
	var ok bool
	if fromDisk {
		img, ok = readFileImage(req.URL.Query().Get("url"))
	} else if m := imageRefPattern.FindStringSubmatch(pathname); m != nil {
		img, ok = r.Get(m[1])
	}
	if !ok {
		if req.Method == http.MethodHead {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(http.StatusNotFound)
			return true
		}
		replyJSON(w, http.StatusNotFound, map[string]string{"error": "image_not_found"})
		return true
	}
	cacheControl := "public, max-age=31536000, immutable"
	if fromDisk {
		cacheControl = "no-store"
	}
	w.Header().Set("Content-Type", img.MimeType)
	w.Header().Set("Content-Length", itoa(int64(len(img.Buffer))))
	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
	if policy := SVGScriptPolicy(img.MimeType); policy != "" {
		w.Header().Set("Content-Security-Policy", policy)
	}
	w.WriteHeader(http.StatusOK)
	if req.Method == http.MethodGet {
		_, _ = w.Write(img.Buffer)
	}
	return true
}
