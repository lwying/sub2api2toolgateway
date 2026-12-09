package service

import (
	"errors"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/tidwall/gjson"
)

// CellSessionRequest carries routing facts, not authorization. The caller must
// also supply the authenticated customer/group when resolving a durable route.
type CellSessionRequest struct {
	ToolResult   bool
	ID           string
	Continuation bool
	SideRequest  bool
}

// ParseCellSessionRequest examines an already validated Messages JSON body. The
// Cell receives the original bytes; arbitrary text and tool schemas are not history.
func ParseCellSessionRequest(header http.Header, body []byte) (CellSessionRequest, error) {
	ids := header.Values(claudeCodeSessionHeader)
	if len(ids) != 1 {
		return CellSessionRequest{}, errors.New("exactly one conversation identifier is required")
	}
	id := ids[0]
	if id == "" || !utf8.ValidString(id) || len(id) > 256 || strings.TrimSpace(id) != id || strings.IndexFunc(id, unicode.IsControl) >= 0 {
		return CellSessionRequest{}, errors.New("invalid conversation identifier")
	}
	r := CellSessionRequest{ID: id, SideRequest: isCellSideRequest(body, false)}
	turns := gjson.GetBytes(body, "messages").Array()
	if len(turns) > 0 && turns[len(turns)-1].Get("role").String() == "user" {
		for _, block := range turns[len(turns)-1].Get("content").Array() {
			if block.Get("type").String() == "tool_result" {
				r.ToolResult = true
				break
			}
		}
	}
	gjson.GetBytes(body, "messages").ForEach(func(_, m gjson.Result) bool {
		if m.Get("role").String() == "assistant" {
			r.Continuation = true
			return false
		}
		if blocks := m.Get("content"); blocks.IsArray() {
			blocks.ForEach(func(_, block gjson.Result) bool {
				switch block.Get("type").String() {
				case "tool_use", "tool_result":
					r.Continuation = true
				}
				return !r.Continuation
			})
		}
		return !r.Continuation
	})
	return r, nil
}

func isCellStatelessSideRequest(body []byte) bool {
	// A request without an explicit ID must have well-formed turns before it can reserve a Cell.
	return isCellSideRequest(body, true)
}

func isCellSideRequest(body []byte, validateMessages bool) bool {
	if validateMessages && !gjson.ValidBytes(body) {
		return false
	}
	root := gjson.ParseBytes(body)
	messages := root.Get("messages")
	if !messages.IsArray() {
		return false
	}
	turns := messages.Array()
	if len(turns) == 0 || turns[len(turns)-1].Get("role").String() != "user" || !isCellToollessSideRequest(body) {
		return false
	}
	if hasAmbiguousCellFields(root, "messages", "tools") {
		return false
	}
	firstRole := ""
	for _, turn := range turns {
		if hasAmbiguousCellFields(turn, "role", "content") {
			return false
		}
		role := turn.Get("role").String()
		content := turn.Get("content")
		if validateMessages {
			switch role {
			case "user", "assistant", "system":
			default:
				return false
			}
			if content.Type != gjson.String && !content.IsArray() {
				return false
			}
		}
		if firstRole == "" && role != "system" {
			if role != "user" {
				return false
			}
			firstRole = role
		}
		if content.IsArray() {
			for _, block := range content.Array() {
				if validateMessages && block.Get("type").Type != gjson.String {
					return false
				}
				if hasAmbiguousCellFields(block, "type") {
					return false
				}
			}
		}
	}
	return firstRole == "user"
}

// GJSON takes the first matching field. The Cell also uses encoding/json,
// which can take a later duplicate or a case-insensitive match.
func hasAmbiguousCellFields(object gjson.Result, fields ...string) bool {
	ambiguous := false
	seen := make(map[string]bool, len(fields))
	object.ForEach(func(key, _ gjson.Result) bool {
		for _, field := range fields {
			if strings.EqualFold(key.Str, field) {
				if key.Str != field || seen[field] {
					ambiguous = true
					return false
				}
				seen[field] = true
			}
		}
		return true
	})
	return ambiguous
}
