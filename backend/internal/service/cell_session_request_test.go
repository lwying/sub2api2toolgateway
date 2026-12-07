package service

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCellSessionRequestContract(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		history    bool
	}{
		{"new", `{"messages":[{"role":"user","content":"assistant tool_result"}],"tools":[{"input_schema":{"type":"tool_result"}}]}`, false},
		{"assistant", `{"messages":[{"role":"assistant","content":[]},{"role":"user","content":"next"}]}`, true},
		{"result", `{"messages":[{"role":"user","content":[{"type":"text","text":"x"},{"type":"tool_result","tool_use_id":"t"}]}]}`, true},
		{"tool_input_not_history", `{"messages":[{"role":"user","content":[{"type":"text","extra":{"type":"tool_result"}}]}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.body)
			original := bytes.Clone(raw)
			hdr := http.Header{}
			hdr.Set("X-Claude-Code-Session-Id", "Session-A")
			r, err := ParseCellSessionRequest(hdr, raw)
			require.NoError(t, err)
			require.Equal(t, "Session-A", r.ID)
			require.Equal(t, tc.history, r.Continuation)
			require.Equal(t, original, raw)
		})
	}
	h := http.Header{}
	h.Set(claudeCodeSessionHeader, strings.Repeat("x", 256))
	r, err := ParseCellSessionRequest(h, []byte(`{"messages":[]}`))
	require.NoError(t, err)
	require.Len(t, r.ID, 256)
	for _, values := range [][]string{nil, {""}, {" leading"}, {"a\tb"}, {"a", "a"}, {strings.Repeat("x", 257)}} {
		_, err := ParseCellSessionRequest(http.Header{"X-Claude-Code-Session-Id": values}, []byte(`{"messages":[]}`))
		require.Error(t, err)
	}
}

func TestCellSessionRequestStatelessSideHistory(t *testing.T) {
	const user = `{"role":"user","content":"prompt"}`
	const assistant = `{"role":"assistant","content":[{"type":"text","text":"tool_result is just text here"}]}`
	const history = user + `,` + assistant + `,` + user
	for _, tc := range []struct {
		name, messages, tools string
		side, continuation    bool
	}{
		{"empty tools", `[` + history + `]`, `,"tools":[]`, true, true},
		{"omitted tools", `[` + history + `]`, "", true, true},
		{"leading system", `[{"role":"system","content":"context"},` + history + `]`, "", true, true},
		{"single user", `[` + user + `]`, "", true, false},
		{"assistant only", `[` + assistant + `]`, "", false, true},
		{"assistant first", `[` + assistant + `,` + user + `]`, "", false, true},
		{"assistant last", `[` + user + `,` + assistant + `]`, "", false, true},
		{"declared tools", `[` + history + `]`, `,"tools":[{"name":"Read"}]`, false, true},
		{"null tools", `[` + history + `]`, `,"tools":null`, false, true},
		{"ambiguous message role", `[` + user + `,` + assistant + `,{"role":"user","Role":"assistant","content":"prompt"}]`, "", false, true},
		{"ambiguous block type", `[` + user + `,{"role":"assistant","content":[{"type":"text","type":"tool_use"}]},` + user + `]`, "", false, true},
		{"tool use", `[` + user + `,{"role":"assistant","content":[{"type":"tool_use"}]},` + user + `]`, "", false, true},
		{"tool result", `[` + user + `,{"role":"user","content":[{"type":"tool_result"}]}]`, "", false, true},
		{"empty messages", `[]`, "", false, false},
		{"object messages", user, "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{}
			h.Set(claudeCodeSessionHeader, "side-session")
			r, err := ParseCellSessionRequest(h, []byte(`{"messages":`+tc.messages+tc.tools+`}`))
			require.NoError(t, err)
			require.Equal(t, tc.side, r.SideRequest)
			require.Equal(t, tc.continuation, r.Continuation)
		})
	}
}
