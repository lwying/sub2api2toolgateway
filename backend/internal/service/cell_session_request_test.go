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
