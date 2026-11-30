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
	ID           string
	Continuation bool
}

// ParseCellSessionRequest examines an already validated Messages JSON body. The
// Cell receives the original bytes; arbitrary text and tool schemas are not history.
func ParseCellSessionRequest(header http.Header, body []byte) (CellSessionRequest, error) {
	ids := header.Values(claudeCodeSessionHeader)
	if len(ids) != 1 {
		return CellSessionRequest{}, errors.New("exactly one conversation identifier is required")
	}
	id := ids[0]
	if id == "" || !utf8.ValidString(id) || len(id) > 256 || utf8.RuneCountInString(id) > 255 || strings.TrimSpace(id) != id || strings.IndexFunc(id, unicode.IsControl) >= 0 {
		return CellSessionRequest{}, errors.New("invalid conversation identifier")
	}
	r := CellSessionRequest{ID: id}
	gjson.GetBytes(body, "messages").ForEach(func(_, m gjson.Result) bool {
		if m.Get("role").String() == "assistant" {
			r.Continuation = true
			return false
		}
		if blocks := m.Get("content"); blocks.IsArray() {
			blocks.ForEach(func(_, block gjson.Result) bool {
				r.Continuation = block.Get("type").String() == "tool_result"
				return !r.Continuation
			})
		}
		return !r.Continuation
	})
	return r, nil
}
