package session

import (
	"encoding/json"
	"unicode/utf16"

	"pimote/internal/protocol"
)

const (
	MaxFrameBytes        = 256 * 1024
	MaxChunkPayloadBytes = MaxFrameBytes - 1024
	JSONChunkBytes       = 32 * 1024
	jsonChunkStride      = 8192
)

// JSONFragment is one streaming JSON chunk.
type JSONFragment struct {
	Offset int
	Data   string
	Final  bool
}

func utf16Len(s string) int {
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

// JSONFragments splits string parts into frame-safe chunks at rune boundaries,
// tracking UTF-16 code-unit offsets to match the browser client.
func JSONFragments(parts []string) []JSONFragment {
	var out []JSONFragment
	data := ""
	bytes := 0
	position := 0
	flush := func() {
		out = append(out, JSONFragment{Offset: position, Data: data, Final: false})
		position += utf16Len(data)
		data = ""
		bytes = 0
	}
	for _, part := range parts {
		runes := []rune(part)
		for i := 0; i < len(runes); {
			// Take up to jsonChunkStride UTF-16 code units.
			units := 0
			end := i
			for end < len(runes) {
				w := 1
				if runes[end] > 0xFFFF {
					w = 2
				}
				if units+w > jsonChunkStride {
					break
				}
				units += w
				end++
			}
			if end == i {
				end++
			}
			piece := string(runes[i:end])
			pieceBytes := len(piece)
			if bytes > 0 && bytes+pieceBytes > JSONChunkBytes {
				flush()
			}
			data += piece
			bytes += pieceBytes
			i = end
		}
	}
	out = append(out, JSONFragment{Offset: position, Data: data, Final: true})
	return out
}

// SerializedMessageJSON builds the streaming array representation of messages.
func SerializedMessageJSON(serialized []string) []string {
	parts := make([]string, 0, len(serialized)*2+2)
	parts = append(parts, "[")
	for i, item := range serialized {
		if i > 0 {
			parts = append(parts, ",")
		}
		parts = append(parts, item)
	}
	parts = append(parts, "]")
	return parts
}

func jsonBytes(v any) int {
	b, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(b)
}

// SnapshotProjection transforms a resync snapshot before framing.
type SnapshotProjection func(*protocol.FullResyncEvent) *protocol.FullResyncEvent

// SendFullResync streams a snapshot as one plain frame or chunked resync events.
func SendFullResync(source *protocol.FullResyncEvent, send func(any) bool, project SnapshotProjection) bool {
	snapshot := source
	if project != nil {
		snapshot = project(source)
	}
	headerOnly := *snapshot
	headerOnly.Messages = []protocol.AgentMessage{}
	headerOnly.BranchEntryIDs = []string{}
	bytes := jsonBytes(headerOnly)

	serialized := make([]string, 0, len(snapshot.Messages))
	messageBytes := make([]int, 0, len(snapshot.Messages))
	hasOversized := false
	for _, msg := range snapshot.Messages {
		raw, _ := json.Marshal(msg)
		encoded := string(raw)
		n := len(raw)
		serialized = append(serialized, encoded)
		messageBytes = append(messageBytes, n)
		if n > MaxChunkPayloadBytes {
			hasOversized = true
		}
		bytes += n + 1
		if bytes > MaxFrameBytes {
			break
		}
	}
	if bytes <= MaxFrameBytes {
		for _, id := range snapshot.BranchEntryIDs {
			bytes += jsonBytes(id) + 1
			if bytes > MaxFrameBytes {
				break
			}
		}
	}
	limit := MaxFrameBytes
	if project != nil {
		limit = MaxChunkPayloadBytes
	}
	if bytes <= limit {
		return send(snapshot)
	}

	for i := len(serialized); i < len(snapshot.Messages); i++ {
		raw, _ := json.Marshal(snapshot.Messages[i])
		serialized = append(serialized, string(raw))
		messageBytes = append(messageBytes, len(raw))
		if len(raw) > MaxChunkPayloadBytes {
			hasOversized = true
		}
	}

	sessionID := snapshot.SessionID
	snapshotID := NewSessionID()
	start := &protocol.FullResyncStartEvent{
		Type:                    "full_resync_start",
		SessionID:               sessionID,
		Cursor:                  snapshot.Cursor,
		ReplayID:                snapshot.ReplayID,
		Reason:                  snapshot.Reason,
		SnapshotID:              snapshotID,
		TotalMessages:           len(snapshot.Messages),
		State:                   snapshot.State,
		PendingSteeringMessages: snapshot.PendingSteeringMessages,
	}
	if snapshot.BranchEntryIDs != nil {
		start.TotalBranchEntryIDs = len(snapshot.BranchEntryIDs)
		start.BranchEntryIDs = snapshot.BranchEntryIDs
	}
	if snapshot.StreamingMessage != nil {
		start.HasStreamingMessage = true
		start.StreamingMessage = snapshot.StreamingMessage
	}
	if snapshot.RunningToolCallIDs != nil {
		start.HasRunningToolCallIDs = true
		start.RunningToolCallIDs = snapshot.RunningToolCallIDs
	}
	if snapshot.CodemodeExecutions != nil {
		start.HasCodemodeExecutions = true
		start.CodemodeExecutions = snapshot.CodemodeExecutions
	}
	if snapshot.Chat != nil {
		start.HasChat = true
		start.Chat = snapshot.Chat
	}
	if !send(start) {
		return false
	}
	if len(snapshot.Messages) > 0 {
		if hasOversized {
			for _, frag := range JSONFragments(SerializedMessageJSON(serialized)) {
				if !send(&protocol.FullResyncJsonChunkEvent{
					Type: "full_resync_json_chunk", SessionID: sessionID, SnapshotID: snapshotID,
					Offset: frag.Offset, Data: frag.Data, Final: frag.Final,
				}) {
					return false
				}
			}
		} else {
			var batch []protocol.AgentMessage
			batchBytes := 2
			offset := 0
			for i, msg := range snapshot.Messages {
				encodedBytes := messageBytes[i] + 1
				if len(batch) > 0 && batchBytes+encodedBytes > MaxChunkPayloadBytes {
					if !send(&protocol.FullResyncChunkEvent{
						Type: "full_resync_chunk", SessionID: sessionID, SnapshotID: snapshotID,
						Offset: offset, Messages: batch,
					}) {
						return false
					}
					offset += len(batch)
					batch = nil
					batchBytes = 2
				}
				batch = append(batch, msg)
				batchBytes += encodedBytes
			}
			if len(batch) > 0 && !send(&protocol.FullResyncChunkEvent{
				Type: "full_resync_chunk", SessionID: sessionID, SnapshotID: snapshotID,
				Offset: offset, Messages: batch,
			}) {
				return false
			}
		}
	}
	if snapshot.BranchEntryIDs != nil {
		var ids []string
		idBytes := 2
		offset := 0
		for _, id := range snapshot.BranchEntryIDs {
			encodedBytes := jsonBytes(id) + 1
			if len(ids) > 0 && idBytes+encodedBytes > MaxFrameBytes-1024 {
				if !send(&protocol.FullResyncBranchChunkEvent{
					Type: "full_resync_branch_chunk", SessionID: sessionID, SnapshotID: snapshotID,
					Offset: offset, IDs: ids,
				}) {
					return false
				}
				offset += len(ids)
				ids = nil
				idBytes = 2
			}
			ids = append(ids, id)
			idBytes += encodedBytes
		}
		if len(ids) > 0 && !send(&protocol.FullResyncBranchChunkEvent{
			Type: "full_resync_branch_chunk", SessionID: sessionID, SnapshotID: snapshotID,
			Offset: offset, IDs: ids,
		}) {
			return false
		}
	}
	type dataField struct {
		name string
		set  bool
		val  any
	}
	fields := []dataField{
		{"streamingMessage", snapshot.StreamingMessage != nil, snapshot.StreamingMessage},
		{"runningToolCallIds", snapshot.RunningToolCallIDs != nil, snapshot.RunningToolCallIDs},
		{"codemodeExecutions", snapshot.CodemodeExecutions != nil, snapshot.CodemodeExecutions},
		{"chat", snapshot.Chat != nil, snapshot.Chat},
	}
	for _, f := range fields {
		if !f.set {
			continue
		}
		raw, _ := json.Marshal(f.val)
		for _, frag := range JSONFragments([]string{string(raw)}) {
			if !send(&protocol.FullResyncDataChunkEvent{
				Type: "full_resync_data_chunk", SessionID: sessionID, SnapshotID: snapshotID,
				Field: f.name, Offset: frag.Offset, Data: frag.Data, Final: frag.Final,
			}) {
				return false
			}
		}
	}
	return true
}

var _ = utf16.Encode
