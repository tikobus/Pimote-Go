package server

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
)

//go:embed browser_inspect_point.js
var inspectPointScript string

var inspectTargetRe = regexp.MustCompile(`(?i)^[a-f0-9]+$`)

// pageEndpoint mirrors browser/inspection.ts pageEndpoint.
func pageEndpoint(cdpURL, targetID string) (string, error) {
	u, err := url.Parse(cdpURL)
	if err != nil {
		return "", errors.New("Unavailable local target")
	}
	if u.Scheme != "ws" {
		return "", errors.New("Unavailable local target")
	}
	host := u.Hostname()
	if host != "127.0.0.1" && host != "localhost" && host != "::1" && host != "[::1]" {
		return "", errors.New("Unavailable local target")
	}
	port := u.Port()
	if port == "" {
		return "", errors.New("Unavailable local target")
	}
	if u.User != nil {
		return "", errors.New("Unavailable local target")
	}
	if !inspectTargetRe.MatchString(targetID) {
		return "", errors.New("Unavailable local target")
	}
	if host == "localhost" {
		host = "127.0.0.1"
	} else if host == "::1" {
		host = "[::1]"
	}
	return fmt.Sprintf("ws://%s:%s/devtools/page/%s", host, port, targetID), nil
}

func inspectPage(ctx context.Context, endpoint string, x, y float64) (map[string]any, error) {
	dialCtx, cancelDial := context.WithTimeout(ctx, 2*time.Second)
	conn, _, err := websocket.Dial(dialCtx, endpoint, nil)
	cancelDial()
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = conn.Close(websocket.StatusNormalClosure, "")
	}()
	conn.SetReadLimit(256 * 1024)

	opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	send := func(payload map[string]any) error {
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		return conn.Write(opCtx, websocket.MessageText, data)
	}
	if err := send(map[string]any{"id": 1, "method": "Page.getFrameTree", "params": map[string]any{}}); err != nil {
		return nil, err
	}
	xJSON, _ := json.Marshal(x)
	yJSON, _ := json.Marshal(y)
	expression := "(" + strings.TrimSpace(inspectPointScript) + ")(" + string(xJSON) + "," + string(yJSON) + ")"
	for {
		_, data, err := conn.Read(opCtx)
		if err != nil {
			return nil, errors.New("Target closed")
		}
		parsed, ok := decodeJSON(data)
		if !ok {
			return nil, errors.New("Inspection failed")
		}
		reply, ok := cleanCDPReplyParsed(parsed)
		if !ok {
			return nil, errors.New("Inspection failed")
		}
		id := int(reply["id"].(float64))
		result := reply["result"].(map[string]any)
		switch id {
		case 1:
			frameID := result["frameTree"].(map[string]any)["frame"].(map[string]any)["id"].(string)
			if err := send(map[string]any{
				"id":     2,
				"method": "Page.createIsolatedWorld",
				"params": map[string]any{"frameId": frameID, "worldName": "pimote-inspector"},
			}); err != nil {
				return nil, err
			}
		case 2:
			contextID := result["executionContextId"]
			if err := send(map[string]any{
				"id":     3,
				"method": "Runtime.evaluate",
				"params": map[string]any{
					"expression":    expression,
					"contextId":     contextID,
					"returnByValue": true,
				},
			}); err != nil {
				return nil, err
			}
		case 3:
			value, _ := result["result"].(map[string]any)["value"].(map[string]any)
			if value == nil {
				return nil, errors.New("Inspection failed")
			}
			return value, nil
		}
	}
}

var _ = strconv.Itoa
