package server

import (
	"errors"
	"math"

	"pimote/internal/protocol"
	"pimote/internal/transcript"
)

const errInvalidTranscriptRequest = "Invalid transcript request"

func strictPositiveInt(v any, max int) (int, bool) {
	switch n := v.(type) {
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || n != math.Trunc(n) || n <= 0 || n > float64(max) {
			return 0, false
		}
		return int(n), true
	case int:
		if n <= 0 || n > max {
			return 0, false
		}
		return n, true
	case int64:
		if n <= 0 || n > int64(max) {
			return 0, false
		}
		return int(n), true
	}
	return 0, false
}

func strictValidID(v any) (string, bool) {
	s, ok := v.(string)
	if !ok || len(s) == 0 || len(s) > 256 {
		return "", false
	}
	return s, true
}

func strictValidIDs(v any, max int) ([]string, bool) {
	items, ok := v.([]any)
	if !ok || len(items) > max {
		return nil, false
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		s, ok := strictValidID(item)
		if !ok {
			return nil, false
		}
		out = append(out, s)
	}
	return out, true
}

// parseTranscriptQueryStrict mirrors shared/src/protocol-validation's
// validQuery plus transcript-request.ts's presence checks.
func parseTranscriptQueryStrict(raw any) (protocol.TranscriptQuery, error) {
	var q protocol.TranscriptQuery
	m, ok := raw.(map[string]any)
	if !ok {
		return q, errors.New(errInvalidTranscriptRequest)
	}
	countRaw, ok := m["count"]
	if !ok {
		return q, errors.New(errInvalidTranscriptRequest)
	}
	count, ok := strictPositiveInt(countRaw, 200)
	if !ok {
		return q, errors.New(errInvalidTranscriptRequest)
	}
	q.Count = count
	if v, present := m["maxBytes"]; present {
		maxBytes, ok := strictPositiveInt(v, 1024*1024)
		if !ok {
			return q, errors.New(errInvalidTranscriptRequest)
		}
		q.MaxBytes = maxBytes
	}
	if v, present := m["leafId"]; present {
		id, ok := strictValidID(v)
		if !ok {
			return q, errors.New(errInvalidTranscriptRequest)
		}
		q.LeafID = id
	}
	if v, present := m["knownEntryIds"]; present {
		ids, ok := strictValidIDs(v, 2048)
		if !ok {
			return q, errors.New(errInvalidTranscriptRequest)
		}
		q.KnownEntryIDs = ids
	}
	anchorRaw, ok := m["anchor"]
	if !ok {
		return q, errors.New(errInvalidTranscriptRequest)
	}
	anchor, ok := anchorRaw.(map[string]any)
	if !ok {
		return q, errors.New(errInvalidTranscriptRequest)
	}
	kind, ok := anchor["kind"].(string)
	if !ok {
		return q, errors.New(errInvalidTranscriptRequest)
	}
	q.Anchor.Kind = kind
	switch kind {
	case "tail":
	case "previous":
		role, ok := strictValidID(anchor["role"])
		if !ok {
			return q, errors.New(errInvalidTranscriptRequest)
		}
		q.Anchor.Role = role
		if v, present := anchor["entryId"]; present {
			id, ok := strictValidID(v)
			if !ok {
				return q, errors.New(errInvalidTranscriptRequest)
			}
			q.Anchor.EntryID = id
		}
	case "before", "after", "around":
		id, ok := strictValidID(anchor["entryId"])
		if !ok {
			return q, errors.New(errInvalidTranscriptRequest)
		}
		q.Anchor.EntryID = id
	default:
		return q, errors.New(errInvalidTranscriptRequest)
	}
	if err := transcript.ValidateQuery(&q); err != nil {
		return q, errors.New(errInvalidTranscriptRequest)
	}
	return q, nil
}

// validateOpenSessionTranscript validates the optional transcript attachment
// exactly like validateTranscriptRequest for open_session.
func validateOpenSessionTranscript(cmd map[string]any) (*protocol.TranscriptAttachment, error) {
	raw, present := cmd["transcript"]
	if !present {
		return nil, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New(errInvalidTranscriptRequest)
	}
	att := &protocol.TranscriptAttachment{}
	if initialRaw, present := m["initial"]; present {
		q, err := parseTranscriptQueryStrict(initialRaw)
		if err != nil {
			return nil, err
		}
		att.Initial = &q
	}
	return att, nil
}

// validateTranscriptCommand mirrors validateTranscriptRequest for
// get_transcript_window and get_entry_content.
func validateTranscriptCommand(typ string, cmd map[string]any) (protocol.TranscriptQuery, []string, *string, error) {
	var q protocol.TranscriptQuery
	var entryIDs []string
	var leafID *string
	if _, ok := strictValidID(cmd["sessionId"]); !ok {
		return q, nil, nil, errors.New(errInvalidTranscriptRequest)
	}
	switch typ {
	case "get_transcript_window":
		source := cmd
		if nested, ok := cmd["query"].(map[string]any); ok && nested != nil {
			source = nested
		} else {
			return q, nil, nil, errors.New(errInvalidTranscriptRequest)
		}
		parsed, err := parseTranscriptQueryStrict(source)
		if err != nil {
			return q, nil, nil, err
		}
		return parsed, nil, nil, nil
	case "get_entry_content":
		raw, present := cmd["entryIds"]
		if !present {
			return q, nil, nil, errors.New(errInvalidTranscriptRequest)
		}
		ids, ok := strictValidIDs(raw, 32)
		if !ok || len(ids) == 0 {
			return q, nil, nil, errors.New(errInvalidTranscriptRequest)
		}
		entryIDs = ids
		if v, present := cmd["leafId"]; present {
			id, ok := strictValidID(v)
			if !ok {
				return q, nil, nil, errors.New(errInvalidTranscriptRequest)
			}
			leafID = &id
		}
		return q, entryIDs, leafID, nil
	}
	return q, nil, nil, errors.New(errInvalidTranscriptRequest)
}
