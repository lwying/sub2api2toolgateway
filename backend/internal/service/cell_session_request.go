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
	if tools := root.Get("tools"); tools.Exists() && tools.Type == gjson.Null {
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

func headerHasAnyValue(header http.Header, key string) bool {
	for _, v := range header.Values(key) {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

func isCellAuxiliaryTextBlock(block gjson.Result, requireText bool) bool {
	if !block.IsObject() || hasAmbiguousCellFields(block, "type", "text", "cache_control") {
		return false
	}
	validFields := true
	block.ForEach(func(k, v gjson.Result) bool {
		switch k.String() {
		case "type", "text":
		case "cache_control":
			if !v.IsObject() {
				validFields = false
				return false
			}
		default:
			validFields = false
			return false
		}
		return true
	})
	if !validFields {
		return false
	}
	if block.Get("type").String() != "text" || block.Get("text").Type != gjson.String {
		return false
	}
	return !requireText || strings.TrimSpace(block.Get("text").String()) != ""
}

func isCellAuxiliaryMessage(msg gjson.Result) bool {
	if !msg.IsObject() || hasAmbiguousCellFields(msg, "role", "content") {
		return false
	}
	validFields := true
	msg.ForEach(func(k, _ gjson.Result) bool {
		if key := k.String(); key != "role" && key != "content" {
			validFields = false
			return false
		}
		return true
	})
	if !validFields || msg.Get("role").String() != "user" {
		return false
	}
	content := msg.Get("content")
	if content.Type == gjson.String {
		return strings.TrimSpace(content.String()) != ""
	}
	if !content.IsArray() {
		return false
	}
	blocks := content.Array()
	if len(blocks) == 0 {
		return false
	}
	hasNonEmpty := false
	for _, block := range blocks {
		if !isCellAuxiliaryTextBlock(block, false) {
			return false
		}
		if strings.TrimSpace(block.Get("text").String()) != "" {
			hasNonEmpty = true
		}
	}
	return hasNonEmpty
}

func isCellAuxiliarySystem(sys gjson.Result) bool {
	if !sys.Exists() || sys.Type == gjson.Null || sys.Type == gjson.String {
		return true
	}
	if !sys.IsArray() {
		return false
	}
	for _, block := range sys.Array() {
		if !isCellAuxiliaryTextBlock(block, false) {
			return false
		}
	}
	return true
}

func isCellWebSearchToolChoice(choice gjson.Result) bool {
	if !choice.IsObject() || hasAmbiguousCellFields(choice, "type", "name") {
		return false
	}
	fieldCount := 0
	validKeys := true
	choice.ForEach(func(k, _ gjson.Result) bool {
		fieldCount++
		switch k.String() {
		case "type", "name":
		default:
			validKeys = false
			return false
		}
		return true
	})
	if !validKeys {
		return false
	}
	switch choice.Get("type").String() {
	case "auto":
		return fieldCount == 1
	case "tool":
		return fieldCount == 2 && choice.Get("name").Type == gjson.String && choice.Get("name").String() == "web_search"
	default:
		return false
	}
}

// isCellNativeWebSearchRequest strictly matches the official Claude Desktop/Code
// native WebSearch side request (single web_search_20250305 server tool with
// auto or forced web_search tool_choice and one user text message). Clients without
// CLAUDE_CODE_GATEWAY_HINT_HEADERS=1 omit X-Claude-Code-Request-Class on these
// requests; forwarding them without the auxiliary class causes the Cell's main
// dynamic-tool decoder to reject the schema-less server tool with HTTP 400.
func isCellNativeWebSearchRequest(body []byte) bool {
	if !gjson.ValidBytes(body) {
		return false
	}
	root := gjson.ParseBytes(body)
	if !root.IsObject() || hasAmbiguousCellFields(root, "tools", "tool_choice", "messages", "system") {
		return false
	}
	tools := root.Get("tools")
	if !tools.IsArray() {
		return false
	}
	toolItems := tools.Array()
	if len(toolItems) != 1 || !toolItems[0].IsObject() {
		return false
	}
	tool := toolItems[0]
	if hasAmbiguousCellFields(tool, "type", "name", "input_schema") {
		return false
	}
	if tool.Get("type").String() != "web_search_20250305" || tool.Get("name").String() != "web_search" || tool.Get("input_schema").Exists() {
		return false
	}
	if !isCellWebSearchToolChoice(root.Get("tool_choice")) {
		return false
	}
	messages := root.Get("messages")
	if !messages.IsArray() {
		return false
	}
	turns := messages.Array()
	if len(turns) != 1 || !isCellAuxiliaryMessage(turns[0]) {
		return false
	}
	return isCellAuxiliarySystem(root.Get("system"))
}

// isCellSingleTurnAuxiliaryRequest strictly matches single-user-message
// toolless auxiliary requests accepted by the Cell's AuxiliaryHandler
// (WebFetch summarization, model-switch check, Auto-mode classifier, etc.).
// Multi-turn toolless side requests are intentionally excluded so they retain
// their existing main-bridge handling.
func isCellSingleTurnAuxiliaryRequest(body []byte) bool {
	if !isCellSideRequest(body, true) {
		return false
	}
	root := gjson.ParseBytes(body)
	if hasAmbiguousCellFields(root, "system") {
		return false
	}
	turns := root.Get("messages").Array()
	if len(turns) != 1 || !isCellAuxiliaryMessage(turns[0]) {
		return false
	}
	return isCellAuxiliarySystem(root.Get("system"))
}

func cellAuxiliarySystemText(sys gjson.Result) string {
	if sys.Type == gjson.String {
		return sys.String()
	}
	if !sys.IsArray() {
		return ""
	}
	var sb strings.Builder
	for _, block := range sys.Array() {
		if block.Get("type").String() == "text" && block.Get("text").Type == gjson.String {
			_, _ = sb.WriteString(block.Get("text").String())
			_ = sb.WriteByte('\n')
		}
	}
	return sb.String()
}

func isCellClassifierPrefillMessage(msg gjson.Result) bool {
	if !msg.IsObject() || hasAmbiguousCellFields(msg, "role", "content") {
		return false
	}
	validFields := true
	msg.ForEach(func(k, _ gjson.Result) bool {
		if key := k.String(); key != "role" && key != "content" {
			validFields = false
			return false
		}
		return true
	})
	if !validFields || msg.Get("role").Type != gjson.String || msg.Get("role").String() != "assistant" {
		return false
	}
	content := msg.Get("content")
	var text string
	switch {
	case content.Type == gjson.String:
		text = content.String()
	case content.IsArray():
		blocks := content.Array()
		if len(blocks) != 1 || !isCellAuxiliaryTextBlock(blocks[0], true) {
			return false
		}
		text = blocks[0].Get("text").String()
	default:
		return false
	}
	switch strings.TrimSpace(text) {
	case "<block>", "<thinking>", "<severity>":
		return true
	default:
		return false
	}
}

func hasCellAutoClassifierAnchor(root gjson.Result) bool {
	stops := root.Get("stop_sequences")
	if stops.IsArray() {
		items := stops.Array()
		if len(items) == 1 {
			if items[0].Type != gjson.String {
				return false
			}
			switch items[0].String() {
			case "</block>", "</severity>":
				return true
			default:
				return false
			}
		}
		if len(items) > 1 {
			return false
		}
	} else if stops.Exists() && stops.Type != gjson.Null {
		return false
	}
	sysText := cellAuxiliarySystemText(root.Get("system"))
	return strings.Contains(sysText, "You are a security monitor for autonomous AI coding agents.") &&
		(strings.Contains(sysText, "<severity>") || strings.Contains(sysText, "<block>"))
}

const maxCellAutoClassifierMessages = 8

// isCellAutoClassifierRequest strictly matches official Claude Desktop/Code
// Auto-mode safety classifier requests (stop_sequences </block> or </severity>,
// or stopless security-monitor system prompt contract), including 2.1.345
// segmented <transcript> user content arrays, bounded consecutive leading user
// messages (1..8 total messages, e.g. GrowthBook cached prefix + transcript),
// optional "tools": null, and an optional trailing bounded assistant XML
// prefill (<block>/<thinking>/<severity>).
func isCellAutoClassifierRequest(body []byte) bool {
	if !gjson.ValidBytes(body) {
		return false
	}
	root := gjson.ParseBytes(body)
	if !root.IsObject() || hasAmbiguousCellFields(root, "model", "messages", "system", "tools", "stream", "stop_sequences", "max_tokens", "thinking") {
		return false
	}
	if stream := root.Get("stream"); stream.Exists() && stream.Type != gjson.False {
		return false
	}
	tools := root.Get("tools")
	if tools.Exists() && tools.Type != gjson.Null && (!tools.IsArray() || len(tools.Array()) > 0) {
		return false
	}
	if !isCellAuxiliarySystem(root.Get("system")) || !hasCellAutoClassifierAnchor(root) {
		return false
	}
	messages := root.Get("messages")
	if !messages.IsArray() {
		return false
	}
	turns := messages.Array()
	if len(turns) < 1 || len(turns) > maxCellAutoClassifierMessages {
		return false
	}
	userCount := len(turns)
	if turns[len(turns)-1].Get("role").String() == "assistant" {
		if len(turns) < 2 || !isCellClassifierPrefillMessage(turns[len(turns)-1]) {
			return false
		}
		userCount = len(turns) - 1
	}
	for i := 0; i < userCount; i++ {
		if !isCellAuxiliaryMessage(turns[i]) {
			return false
		}
	}
	return true
}

func shouldInferCellAuxiliaryClass(header http.Header, body []byte, r *CellRoute) bool {
	if r == nil || r.post.New || r.post.CountOnly || r.syntheticSession {
		return false
	}
	if len(header.Values("X-Claude-Code-Request-Class")) != 0 {
		return false
	}
	if headerHasAnyValue(header, "X-Claude-Code-Agent-Id") || headerHasAnyValue(header, "X-AGW-Branch") {
		return false
	}
	return isCellNativeWebSearchRequest(body) || isCellSingleTurnAuxiliaryRequest(body) || isCellAutoClassifierRequest(body)
}
