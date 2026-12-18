package transcript

import (
	"math"

	"pimote/internal/jsonutil"
)

const (
	ChatPostType    = "pimote:chat-post"
	ChatPostHandled = "pimote:chat-post-handled"
	ChatPostRewound = "pimote:chat-post-rewound"
	ChatShared      = "pimote:shared-chat"
)

type ChatSubmission struct {
	ID       string
	Username string
}

type ChatPost struct {
	Submission ChatSubmission
	Shared     *bool
	Message    string
	Delivery   string
	Timestamp  float64
	Images     []map[string]any
}

func readChatPost(entry map[string]any) *ChatPost {
	if jsonutil.Str(entry, "customType") != ChatPostType {
		return nil
	}
	data, ok := jsonutil.Map(entry["data"])
	if !ok {
		return nil
	}
	message, messageOK := jsonutil.String(data, "message")
	delivery, _ := jsonutil.String(data, "delivery")
	if !messageOK || (delivery != "steer" && delivery != "followUp" && delivery != "nextTurn") {
		return nil
	}
	timestamp, ok := jsonutil.Number(data["timestamp"])
	if !ok || math.IsNaN(timestamp) || math.IsInf(timestamp, 0) {
		return nil
	}
	submission, ok := jsonutil.Map(data["submission"])
	if !ok {
		return nil
	}
	id, idOK := jsonutil.String(submission, "id")
	username, userOK := jsonutil.String(submission, "username")
	if !idOK || !userOK {
		return nil
	}
	post := &ChatPost{
		Submission: ChatSubmission{ID: id, Username: username},
		Message:    message,
		Delivery:   delivery,
		Timestamp:  timestamp,
	}
	if rawImages, ok := data["images"].([]any); ok {
		images := make([]map[string]any, 0, len(rawImages))
		allValid := true
		for _, raw := range rawImages {
			img, ok := raw.(map[string]any)
			if !ok || jsonutil.Str(img, "type") != "image" {
				allValid = false
				break
			}
			if _, ok := jsonutil.String(img, "mimeType"); !ok {
				allValid = false
				break
			}
			if _, ok := jsonutil.String(img, "data"); !ok {
				allValid = false
				break
			}
			images = append(images, map[string]any{"type": "image", "mimeType": jsonutil.Str(img, "mimeType"), "data": jsonutil.Str(img, "data")})
		}
		if allValid {
			post.Images = images
		}
	}
	if shared, ok := data["shared"].(bool); ok {
		post.Shared = &shared
	}
	return post
}

func userMessageForPost(post *ChatPost) map[string]any {
	var content any = post.Message
	if len(post.Images) > 0 {
		blocks := make([]any, 0, len(post.Images)+1)
		blocks = append(blocks, map[string]any{"type": "text", "text": post.Message})
		for _, img := range post.Images {
			blocks = append(blocks, img)
		}
		content = blocks
	}
	return map[string]any{
		"role":      "user",
		"content":   content,
		"timestamp": post.Timestamp,
		"submission": map[string]any{
			"id":       post.Submission.ID,
			"username": post.Submission.Username,
		},
	}
}

func rewoundPostIds(branch []map[string]any) map[string]bool {
	ids := map[string]bool{}
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") == "custom" && jsonutil.Str(entry, "customType") == ChatPostRewound {
			if data, ok := jsonutil.String(entry, "data"); ok {
				ids[data] = true
			}
		}
	}
	return ids
}

// StagedChatPosts returns chat posts not yet received by Pi or marked handled.
func StagedChatPosts(branch []map[string]any) []*ChatPost {
	posts := map[string]*ChatPost{}
	order := []string{}
	rewound := rewoundPostIds(branch)
	received := map[string]bool{}
	handled := map[string]bool{}
	for _, entry := range branch {
		if jsonutil.Str(entry, "type") == "custom" {
			if post := readChatPost(entry); post != nil && !rewound[post.Submission.ID] {
				if _, exists := posts[post.Submission.ID]; !exists {
					order = append(order, post.Submission.ID)
				}
				posts[post.Submission.ID] = post
			} else if jsonutil.Str(entry, "customType") == ChatPostHandled {
				if data, ok := jsonutil.String(entry, "data"); ok {
					handled[data] = true
				}
			}
		} else if jsonutil.Str(entry, "type") == "message" {
			if msg, ok := jsonutil.Map(entry["message"]); ok && jsonutil.Str(msg, "role") == "user" {
				if sub, ok := jsonutil.Map(entry["submission"]); ok {
					if id, ok := jsonutil.String(sub, "id"); ok {
						received[id] = true
					}
				}
			}
		}
	}
	staged := make([]*ChatPost, 0)
	for _, id := range order {
		if received[id] || handled[id] {
			continue
		}
		staged = append(staged, posts[id])
	}
	return staged
}
