//go:build unit

package service

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/model"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func countAuditSSEEventFrames(body string, eventName string) int {
	count := 0
	for _, line := range strings.Split(body, "\n") {
		if strings.TrimSpace(line) == "event: "+eventName {
			count++
		}
	}
	return count
}

func findAuditSSEDataPayload(t *testing.T, body string, eventName string) gjson.Result {
	t.Helper()
	lines := strings.Split(body, "\n")
	for i := 0; i < len(lines); i++ {
		if strings.TrimSpace(lines[i]) != "event: "+eventName {
			continue
		}
		for j := i + 1; j < len(lines); j++ {
			trimmed := strings.TrimSpace(lines[j])
			if trimmed == "" {
				break
			}
			if strings.HasPrefix(trimmed, "data:") {
				return gjson.Parse(strings.TrimSpace(strings.TrimPrefix(trimmed, "data:")))
			}
		}
	}
	t.Fatalf("event %q not found in SSE body: %q", eventName, body)
	return gjson.Result{}
}

// TestResponsesPreOutputFailedAfterKeepaliveEmitsSSEForPassthroughRule verifies
// that once keepalive bytes have committed HTTP 200 text/event-stream, a
// pre-output response.failed matching an error passthrough rule emits a valid
// SSE response.failed frame instead of appending bare JSON onto the stream.
func TestResponsesPreOutputFailedAfterKeepaliveEmitsSSEForPassthroughRule(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const (
		internalHint  = "audit-internal-safety-hint"
		customMessage = "Custom safe passthrough message"
	)

	failedPayload := `{"type":"response.failed","sequence_number":1,"response":{"id":"resp_ka","status":"failed","error":{"type":"invalid_request_error","code":"invalid_prompt","message":"` + internalHint + `: rejected"}}}`
	stream := "event: response.created\n" +
		`data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_ka","status":"in_progress"}}` + "\n\n" +
		"event: response.failed\n" +
		"data: " + failedPayload + "\n\n"

	for _, passthrough := range []bool{false, true} {
		name := "native"
		if passthrough {
			name = "passthrough"
		}
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			msg := customMessage
			svcEP := &ErrorPassthroughService{}
			svcEP.setLocalCache([]*model.ErrorPassthroughRule{{
				ID:             1,
				Name:           "custom-msg-rule",
				Enabled:        true,
				Platforms:      []string{PlatformOpenAI},
				Keywords:       []string{internalHint},
				MatchMode:      model.MatchModeAny,
				CustomMessage:  &msg,
				SkipMonitoring: false,
			}})
			BindErrorPassthroughService(c, svcEP)

			// Simulate a queue-wait or stream keepalive that already committed HTTP 200 SSE headers.
			c.Header("Content-Type", "text/event-stream")
			n, writeErr := c.Writer.Write([]byte(":\n\n"))
			require.NoError(t, writeErr)
			RecordOpenAIStreamKeepaliveBytes(c, n)

			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(stream)),
			}
			svc := &OpenAIGatewayService{cfg: &config.Config{Gateway: config.GatewayConfig{
				MaxLineSize: defaultMaxLineSize,
			}}}
			account := &Account{ID: 201, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}

			var err error
			if passthrough {
				_, err = svc.handleStreamingResponsePassthrough(c.Request.Context(), resp, c, account, time.Now(), "gpt-5.6", "gpt-5.6")
			} else {
				_, err = svc.handleStreamingResponseWithReasoning(c.Request.Context(), resp, c, account, time.Now(), "gpt-5.6", "gpt-5.6", "")
			}

			require.Error(t, err)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Contains(t, rec.Header().Get("Content-Type"), "text/event-stream")

			body := rec.Body.String()
			require.True(t, strings.HasPrefix(body, ":\n\n"), "body: %q", body)
			for _, line := range strings.Split(body, "\n") {
				trimmed := strings.TrimSpace(line)
				require.False(t, strings.HasPrefix(trimmed, "{"), "bare JSON line appended to committed SSE stream: %q", body)
			}
			require.Equal(t, 1, countAuditSSEEventFrames(body, "response.failed"), "body: %q", body)
			terminal := findAuditSSEDataPayload(t, body, "response.failed")
			require.Equal(t, customMessage, terminal.Get("response.error.message").String())
			require.NotContains(t, body, internalHint)
		})
	}
}

type keepaliveSignalRecorder struct {
	*httptest.ResponseRecorder
	once             sync.Once
	keepaliveWritten chan struct{}
}

func newKeepaliveSignalRecorder() *keepaliveSignalRecorder {
	return &keepaliveSignalRecorder{
		ResponseRecorder: httptest.NewRecorder(),
		keepaliveWritten: make(chan struct{}),
	}
}

func (r *keepaliveSignalRecorder) Write(p []byte) (int, error) {
	n, err := r.ResponseRecorder.Write(p)
	if bytes.HasPrefix(p, []byte(":")) {
		r.once.Do(func() { close(r.keepaliveWritten) })
	}
	return n, err
}

func (r *keepaliveSignalRecorder) WriteString(s string) (int, error) {
	n, err := r.ResponseRecorder.WriteString(s)
	if strings.HasPrefix(s, ":") {
		r.once.Do(func() { close(r.keepaliveWritten) })
	}
	return n, err
}

// TestPassthroughEOFResponseFailedSynthesisStopsKeepaliveBeforeWrite checks
// that EOF synthesis in handleStreamingResponsePassthrough stops the active
// keepalive goroutine before writing to the underlying ResponseWriter (verified
// cleanly under -race).
func TestPassthroughEOFResponseFailedSynthesisStopsKeepaliveBeforeWrite(t *testing.T) {
	gin.SetMode(gin.TestMode)

	rec := newKeepaliveSignalRecorder()
	pr, pw := io.Pipe()
	go func() {
		defer func() { _ = pw.Close() }()
		_, _ = io.WriteString(pw, "event: response.created\ndata: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"resp_race\",\"status\":\"in_progress\"}}\n\n")
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-rec.keepaliveWritten:
		case <-timer.C:
		}
		// Send bare error followed by immediate EOF so ensureResponseFailedTerminal synthesizes response.failed.
		_, _ = io.WriteString(pw, "event: error\ndata: {\"type\":\"error\",\"code\":\"invalid_prompt\",\"message\":\"blocked\"}\n\n")
	}()

	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       pr,
	}
	svc := &OpenAIGatewayService{cfg: &config.Config{Gateway: config.GatewayConfig{
		MaxLineSize:             defaultMaxLineSize,
		StreamKeepaliveInterval: 1,
	}}}
	account := &Account{ID: 202, Platform: PlatformOpenAI, Type: AccountTypeOAuth}

	_, err := svc.handleStreamingResponsePassthrough(c.Request.Context(), resp, c, account, time.Now(), "gpt-5.6", "gpt-5.6")
	require.Error(t, err)
	select {
	case <-rec.keepaliveWritten:
	default:
		t.Fatal("expected keepalive beat to be written before EOF synthesis")
	}
	body := rec.Body.String()
	require.Contains(t, body, ":")
	require.Equal(t, 1, countAuditSSEEventFrames(body, "response.failed"), "body: %q", body)
}
