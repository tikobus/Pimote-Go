package server

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"regexp"
	"strings"
)

func decodeJSON(data []byte) (any, bool) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, false
	}
	return v, true
}

func asObject(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok
}

func asNumber(v any) (float64, bool) {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		if err != nil {
			return 0, false
		}
		return f, true
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	}
	return 0, false
}

func copyStringField(m, out map[string]any, key string, required bool) bool {
	v, ok := m[key]
	if !ok {
		return !required
	}
	s, ok := v.(string)
	if !ok {
		return false
	}
	out[key] = s
	return true
}

func copyBoolField(m, out map[string]any, key string, required bool) bool {
	v, ok := m[key]
	if !ok {
		return !required
	}
	b, ok := v.(bool)
	if !ok {
		return false
	}
	out[key] = b
	return true
}

func copyNumField(m, out map[string]any, key string, required, integer bool, min, max float64) bool {
	v, ok := m[key]
	if !ok {
		return !required
	}
	f, ok := asNumber(v)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return false
	}
	if integer && math.Trunc(f) != f {
		return false
	}
	if f < min || f > max {
		return false
	}
	out[key] = f
	return true
}

func copyEnumStringField(m, out map[string]any, key string, required bool, allowed map[string]bool) (string, bool) {
	v, ok := m[key]
	if !ok {
		if required {
			return "", false
		}
		return "", true
	}
	s, ok := v.(string)
	if !ok || !allowed[s] {
		return "", false
	}
	out[key] = s
	return s, true
}

func copyOptionalStringArray(m, out map[string]any, key string) bool {
	v, ok := m[key]
	if !ok {
		return true
	}
	arr, ok := v.([]any)
	if !ok {
		return false
	}
	res := make([]any, 0, len(arr))
	for _, item := range arr {
		s, ok := item.(string)
		if !ok {
			return false
		}
		res = append(res, s)
	}
	out[key] = res
	return true
}

func utf16Length(s string) int {
	n := 0
	for _, r := range s {
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
	}
	return n
}

// ---- CLI response (CliResponse) ----

func cleanCliResponse(data []byte) (map[string]any, bool) {
	parsed, ok := decodeJSON(data)
	if !ok {
		return nil, false
	}
	root, ok := asObject(parsed)
	if !ok {
		return nil, false
	}
	success, ok := root["success"].(bool)
	if !ok || !success {
		return nil, false
	}
	dataVal, ok := root["data"]
	if !ok {
		return nil, false
	}
	dm, ok := asObject(dataVal)
	if !ok {
		return nil, false
	}
	out := map[string]any{}
	if !copyBoolField(dm, out, "connected", false) {
		return nil, false
	}
	if !copyBoolField(dm, out, "enabled", false) {
		return nil, false
	}
	if !copyNumField(dm, out, "port", false, true, 1, 65535) {
		return nil, false
	}
	if !copyStringField(dm, out, "cdpUrl", false) {
		return nil, false
	}
	return out, true
}

// ---- Stream messages (StreamMessage) ----

func cleanStreamParsed(parsed any) (map[string]any, bool) {
	m, ok := asObject(parsed)
	if !ok {
		return nil, false
	}
	typ, ok := m["type"].(string)
	if !ok {
		return nil, false
	}
	out := map[string]any{"type": typ}
	switch typ {
	case "status":
		if !copyBoolField(m, out, "connected", true) {
			return nil, false
		}
		if !copyNumField(m, out, "viewportWidth", true, false, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
		if !copyNumField(m, out, "viewportHeight", true, false, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
	case "url":
		if !copyStringField(m, out, "url", true) {
			return nil, false
		}
	case "frame_clear":
	case "frame":
		if !copyNumField(m, out, "seq", true, true, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
		if !copyStringField(m, out, "data", true) {
			return nil, false
		}
		metaVal, ok := m["metadata"]
		if !ok {
			return nil, false
		}
		mm, ok := asObject(metaVal)
		if !ok {
			return nil, false
		}
		metaOut := map[string]any{}
		for _, key := range []string{"deviceWidth", "deviceHeight"} {
			if !copyNumField(mm, metaOut, key, true, false, math.Inf(-1), math.Inf(1)) {
				return nil, false
			}
		}
		for _, key := range []string{"pageScaleFactor", "offsetTop", "scrollOffsetX", "scrollOffsetY", "timestamp"} {
			if !copyNumField(mm, metaOut, key, false, false, math.Inf(-1), math.Inf(1)) {
				return nil, false
			}
		}
		out["metadata"] = metaOut
	case "tabs":
		tabsVal, ok := m["tabs"]
		if !ok {
			return nil, false
		}
		arr, ok := tabsVal.([]any)
		if !ok {
			return nil, false
		}
		tabs := make([]any, 0, len(arr))
		for _, item := range arr {
			tm, ok := asObject(item)
			if !ok {
				return nil, false
			}
			tout := map[string]any{}
			if !copyStringField(tm, tout, "tabId", true) {
				return nil, false
			}
			if !copyStringField(tm, tout, "targetId", false) {
				return nil, false
			}
			if !copyBoolField(tm, tout, "active", true) {
				return nil, false
			}
			if !copyStringField(tm, tout, "title", true) {
				return nil, false
			}
			if !copyStringField(tm, tout, "url", true) {
				return nil, false
			}
			tabs = append(tabs, tout)
		}
		out["tabs"] = tabs
	default:
		return nil, false
	}
	return out, true
}

// ---- Preview / viewer messages ----

func cleanPreviewParsed(parsed any) (map[string]any, bool) {
	m, ok := asObject(parsed)
	if !ok {
		return nil, false
	}
	typ, ok := m["type"].(string)
	if !ok {
		return nil, false
	}
	out := map[string]any{"type": typ}
	switch typ {
	case "ack":
		if !copyNumField(m, out, "seq", true, true, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
	case "config":
		f, ok := asNumber(m["maxFps"])
		if !ok || (f != 2 && f != 5) {
			return nil, false
		}
		out["maxFps"] = f
	default:
		return nil, false
	}
	return out, true
}

var switchTabRe = regexp.MustCompile(`^t[0-9]+$`)

func cleanViewerParsed(parsed any) (map[string]any, bool) {
	m, ok := asObject(parsed)
	if !ok {
		return nil, false
	}
	typ, ok := m["type"].(string)
	if !ok {
		return nil, false
	}
	out := map[string]any{"type": typ}
	switch typ {
	case "ack":
		if !copyNumField(m, out, "seq", true, true, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
	case "input_mouse":
		if !copyNumField(m, out, "x", true, false, 0, 65535) || !copyNumField(m, out, "y", true, false, 0, 65535) {
			return nil, false
		}
		if _, ok := copyEnumStringField(m, out, "eventType", true, map[string]bool{
			"mouseMoved": true, "mouseWheel": true, "mousePressed": true, "mouseReleased": true,
		}); !ok {
			return nil, false
		}
		if !copyStringField(m, out, "button", false) {
			return nil, false
		}
		for _, key := range []string{"buttons", "modifiers", "clickCount", "deltaX", "deltaY"} {
			if !copyNumField(m, out, key, false, false, math.Inf(-1), math.Inf(1)) {
				return nil, false
			}
		}
	case "input_keyboard":
		if _, ok := copyEnumStringField(m, out, "eventType", true, map[string]bool{
			"keyDown": true, "keyUp": true, "rawKeyDown": true, "char": true,
		}); !ok {
			return nil, false
		}
		if !copyNumField(m, out, "modifiers", false, false, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
		for _, key := range []string{"key", "code", "text"} {
			if !copyStringField(m, out, key, false) {
				return nil, false
			}
		}
		if !copyNumField(m, out, "windowsVirtualKeyCode", false, false, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
		if !copyOptionalStringArray(m, out, "commands") {
			return nil, false
		}
	case "input_touch":
		if _, ok := copyEnumStringField(m, out, "eventType", true, map[string]bool{
			"touchStart": true, "touchMove": true, "touchEnd": true, "touchCancel": true,
		}); !ok {
			return nil, false
		}
		if !copyNumField(m, out, "modifiers", false, false, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
		tpVal, ok := m["touchPoints"]
		if !ok {
			return nil, false
		}
		arr, ok := tpVal.([]any)
		if !ok || len(arr) > 10 {
			return nil, false
		}
		touchPoints := make([]any, 0, len(arr))
		for _, item := range arr {
			pm, ok := asObject(item)
			if !ok {
				return nil, false
			}
			pout := map[string]any{}
			if !copyNumField(pm, pout, "x", true, false, 0, 65535) || !copyNumField(pm, pout, "y", true, false, 0, 65535) {
				return nil, false
			}
			if !copyNumField(pm, pout, "id", false, false, math.Inf(-1), math.Inf(1)) {
				return nil, false
			}
			touchPoints = append(touchPoints, pout)
		}
		out["touchPoints"] = touchPoints
	case "input_insert_text":
		if !copyStringField(m, out, "text", true) {
			return nil, false
		}
	case "inspect":
		if !copyNumField(m, out, "id", true, true, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
		if !copyNumField(m, out, "x", true, false, 0, 65535) || !copyNumField(m, out, "y", true, false, 0, 65535) {
			return nil, false
		}
	case "back", "forward", "reload":
	case "navigate":
		v, ok := m["url"].(string)
		if !ok || utf16Length(v) > 8192 {
			return nil, false
		}
		out["url"] = v
	case "switch_tab":
		v, ok := m["tabId"].(string)
		if !ok || !switchTabRe.MatchString(v) {
			return nil, false
		}
		out["tabId"] = v
	case "viewport":
		if !copyNumField(m, out, "width", true, true, 100, 4096) || !copyNumField(m, out, "height", true, true, 100, 4096) {
			return nil, false
		}
	default:
		return nil, false
	}
	return out, true
}

// ---- Inspection payload + CDP replies ----

func cleanInspectionParsed(parsed any) (map[string]any, bool) {
	m, ok := asObject(parsed)
	if !ok {
		return nil, false
	}
	out := map[string]any{}
	if !copyStringField(m, out, "url", true) || !copyStringField(m, out, "title", true) {
		return nil, false
	}
	if !copyNumField(m, out, "scrollX", true, false, math.Inf(-1), math.Inf(1)) ||
		!copyNumField(m, out, "scrollY", true, false, math.Inf(-1), math.Inf(1)) {
		return nil, false
	}
	elVal, ok := m["elements"]
	if !ok {
		return nil, false
	}
	arr, ok := elVal.([]any)
	if !ok {
		return nil, false
	}
	elements := make([]any, 0, len(arr))
	for _, item := range arr {
		em, ok := asObject(item)
		if !ok {
			return nil, false
		}
		eout := map[string]any{}
		for _, key := range []string{"selector", "text", "tag", "html"} {
			if !copyStringField(em, eout, key, true) {
				return nil, false
			}
		}
		stylesVal, ok := em["styles"]
		if !ok {
			return nil, false
		}
		sm, ok := asObject(stylesVal)
		if !ok {
			return nil, false
		}
		sout := map[string]any{}
		for _, key := range []string{"display", "font", "color", "margin", "padding", "gap"} {
			if !copyStringField(sm, sout, key, true) {
				return nil, false
			}
		}
		eout["styles"] = sout
		for _, key := range []string{"x", "y", "width", "height"} {
			if !copyNumField(em, eout, key, true, false, math.Inf(-1), math.Inf(1)) {
				return nil, false
			}
		}
		elements = append(elements, eout)
	}
	out["elements"] = elements
	return out, true
}

func cleanCDPReplyParsed(parsed any) (map[string]any, bool) {
	m, ok := asObject(parsed)
	if !ok {
		return nil, false
	}
	idVal, ok := asNumber(m["id"])
	if !ok || math.Trunc(idVal) != idVal || idVal < 1 || idVal > 3 {
		return nil, false
	}
	resultVal, ok := m["result"]
	if !ok {
		return nil, false
	}
	rm, ok := asObject(resultVal)
	if !ok {
		return nil, false
	}
	switch int(idVal) {
	case 1:
		ftVal, ok := rm["frameTree"]
		if !ok {
			return nil, false
		}
		ft, ok := asObject(ftVal)
		if !ok {
			return nil, false
		}
		frameVal, ok := ft["frame"]
		if !ok {
			return nil, false
		}
		frame, ok := asObject(frameVal)
		if !ok {
			return nil, false
		}
		frameOut := map[string]any{}
		if !copyStringField(frame, frameOut, "id", true) {
			return nil, false
		}
		return map[string]any{
			"id": 1.0,
			"result": map[string]any{
				"frameTree": map[string]any{"frame": frameOut},
			},
		}, true
	case 2:
		ctxOut := map[string]any{}
		if !copyNumField(rm, ctxOut, "executionContextId", true, true, math.Inf(-1), math.Inf(1)) {
			return nil, false
		}
		return map[string]any{"id": 2.0, "result": map[string]any{"executionContextId": ctxOut["executionContextId"]}}, true
	default:
		resVal, ok := rm["result"]
		if !ok {
			return nil, false
		}
		resm, ok := asObject(resVal)
		if !ok {
			return nil, false
		}
		valueVal, ok := resm["value"]
		if !ok {
			return nil, false
		}
		value, ok := cleanInspectionParsed(valueVal)
		if !ok {
			return nil, false
		}
		return map[string]any{"id": 3.0, "result": map[string]any{"result": map[string]any{"value": value}}}, true
	}
}

var _ = strings.TrimSpace
