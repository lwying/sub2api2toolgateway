//go:build unit

package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/securityaudit"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type handlerLogSinkCapture struct {
	mu     sync.Mutex
	events []*logger.LogEvent
}

func (s *handlerLogSinkCapture) WriteLogEvent(event *logger.LogEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *handlerLogSinkCapture) list() []*logger.LogEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*logger.LogEvent, len(s.events))
	copy(out, s.events)
	return out
}

func assertNoDuplicateJSONKeysInLine(t *testing.T, line string) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewBufferString(line))
	dec.UseNumber()
	tok, err := dec.Token()
	require.NoError(t, err, "line=%s", line)
	delim, ok := tok.(json.Delim)
	require.True(t, ok && delim == '{', "expected JSON object in %s", line)

	var walkObject func() map[string]any
	var walkValue func(tok json.Token) any
	walkObject = func() map[string]any {
		obj := make(map[string]any)
		for dec.More() {
			keyTok, err := dec.Token()
			require.NoError(t, err, "line=%s", line)
			key, ok := keyTok.(string)
			require.True(t, ok, "expected string key in %s", line)
			if _, exists := obj[key]; exists {
				t.Fatalf("duplicate JSON key %q found in log line: %s", key, line)
			}
			valTok, err := dec.Token()
			require.NoError(t, err, "line=%s", line)
			obj[key] = walkValue(valTok)
		}
		endTok, err := dec.Token()
		require.NoError(t, err, "line=%s", line)
		require.Equal(t, json.Delim('}'), endTok, "line=%s", line)
		return obj
	}
	walkValue = func(tok json.Token) any {
		if d, ok := tok.(json.Delim); ok {
			switch d {
			case '{':
				return walkObject()
			case '[':
				var arr []any
				for dec.More() {
					elemTok, err := dec.Token()
					require.NoError(t, err, "line=%s", line)
					arr = append(arr, walkValue(elemTok))
				}
				endTok, err := dec.Token()
				require.NoError(t, err, "line=%s", line)
				require.Equal(t, json.Delim(']'), endTok, "line=%s", line)
				return arr
			}
		}
		return tok
	}

	return walkObject()
}

func captureLoggerJSONOutput(t *testing.T, fn func(sink *handlerLogSinkCapture)) ([]string, []*logger.LogEvent) {
	t.Helper()
	origStdout := os.Stdout
	origStderr := os.Stderr
	prOut, pwOut, err := os.Pipe()
	require.NoError(t, err)
	prErr, pwErr, err := os.Pipe()
	require.NoError(t, err)

	outDone := make(chan []byte, 1)
	errDone := make(chan []byte, 1)
	go func() {
		b, _ := io.ReadAll(prOut)
		outDone <- b
	}()
	go func() {
		b, _ := io.ReadAll(prErr)
		errDone <- b
	}()

	os.Stdout = pwOut
	os.Stderr = pwErr
	t.Cleanup(func() {
		os.Stdout = origStdout
		os.Stderr = origStderr
		_ = pwOut.Close()
		_ = prOut.Close()
		_ = pwErr.Close()
		_ = prErr.Close()
		logger.SetSink(nil)
		_ = logger.Init(logger.InitOptions{
			Level:       "info",
			Format:      "json",
			ServiceName: "sub2api",
			Environment: "test",
			Output:      logger.OutputOptions{ToStdout: false, ToFile: false},
		})
	})

	require.NoError(t, logger.Init(logger.InitOptions{
		Level:       "info",
		Format:      "json",
		ServiceName: "sub2api",
		Environment: "test",
		Output:      logger.OutputOptions{ToStdout: true, ToFile: false},
	}))
	sink := &handlerLogSinkCapture{}
	logger.SetSink(sink)

	fn(sink)

	os.Stdout = origStdout
	os.Stderr = origStderr
	require.NoError(t, logger.Init(logger.InitOptions{
		Level:       "info",
		Format:      "json",
		ServiceName: "sub2api",
		Environment: "test",
		Output:      logger.OutputOptions{ToStdout: false, ToFile: false},
	}))
	_ = pwOut.Close()
	_ = pwErr.Close()

	rawOut := string(<-outDone)
	rawErr := string(<-errDone)

	var lines []string
	for _, chunk := range []string{rawOut, rawErr} {
		for _, line := range strings.Split(strings.TrimSpace(chunk), "\n") {
			line = strings.TrimSpace(line)
			if line != "" {
				lines = append(lines, line)
			}
		}
	}
	return lines, sink.list()
}

func TestRequestLoggerChain_ZeroDuplicateJSONKeysAcrossSecurityAuditAndGatewayWarnings(t *testing.T) {
	gin.SetMode(gin.TestMode)

	for _, tc := range []struct {
		name               string
		preExistingClientID string
		expectRegenerated  bool
	}{
		{
			name:               "fresh client_request_id",
			preExistingClientID: "",
			expectRegenerated:  true,
		},
		{
			name:               "invalid pre-existing client_request_id regenerated",
			preExistingClientID: strings.Repeat("x", 200),
			expectRegenerated:  true,
		},
		{
			name:               "valid pre-existing client_request_id preserved",
			preExistingClientID: "valid-cid-keep-123",
			expectRegenerated:  false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
			coordinator := securityaudit.NewCoordinator(nil, engine)
			groupID := int64(42)
			apiKey := &service.APIKey{
				ID:      77,
				UserID:  99,
				GroupID: &groupID,
				Group:   &service.Group{ID: groupID, Name: "cell-group", Platform: service.PlatformAnthropic},
			}
			subject := middleware2.AuthSubject{UserID: 99, Concurrency: 2}

			var respClientReqID string
			lines, events := captureLoggerJSONOutput(t, func(_ *handlerLogSinkCapture) {
				r := gin.New()
				r.Use(middleware2.RequestLogger())
				r.Use(middleware2.Logger())
				r.Use(middleware2.ClientRequestID())
				r.POST("/v1/messages", func(c *gin.Context) {
					reqLog := requestLogger(
						c,
						"handler.gateway.messages",
						zap.Int64("user_id", subject.UserID),
						zap.Int64("api_key_id", apiKey.ID),
						zap.Any("group_id", apiKey.GroupID),
					).With(
						zap.String("model", "claude-sonnet-4-5"),
						zap.Bool("stream", true),
					)

					runSecurityAudit(c, reqLog, coordinator, nil, apiKey, subject, service.ContentModerationProtocolAnthropicMessages, "claude-sonnet-4-5", []byte(`{"messages":[{"role":"user","content":"hi"}]}`), "http")
					reqLog.Warn("gateway.cell_segment_error", zap.String("reason", "rate_limited"))
					reqLog.Warn("gateway.user_slot_acquire_failed", zap.String("reason", "concurrency_full"))
					c.Status(http.StatusOK)
				})

				w := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
				req.Header.Set("X-Request-ID", "rid-handler-test-1")
				if tc.preExistingClientID != "" {
					req = req.WithContext(context.WithValue(req.Context(), ctxkey.ClientRequestID, tc.preExistingClientID))
				}
				r.ServeHTTP(w, req)
				require.Equal(t, http.StatusOK, w.Code)
				respClientReqID = w.Header().Get("X-Client-Request-ID")
			})

			require.NotEmpty(t, respClientReqID)
			if tc.expectRegenerated {
				require.Len(t, respClientReqID, 36)
				require.NotEqual(t, tc.preExistingClientID, respClientReqID)
			} else {
				require.Equal(t, tc.preExistingClientID, respClientReqID)
			}

			seenMsgs := make(map[string]map[string]any)
			for _, line := range lines {
				obj := assertNoDuplicateJSONKeysInLine(t, line)
				if msg, _ := obj["msg"].(string); msg != "" {
					seenMsgs[msg] = obj
				}
			}

			for _, msg := range []string{
				"security_audit.gateway_check_start",
				"security_audit.gateway_check_done",
				"gateway.cell_segment_error",
				"gateway.user_slot_acquire_failed",
			} {
				obj, ok := seenMsgs[msg]
				require.True(t, ok, "expected log message %q in captured JSON lines", msg)
				require.Equal(t, "rid-handler-test-1", obj["request_id"], "msg=%s", msg)
				require.Equal(t, respClientReqID, obj["client_request_id"], "msg=%s", msg)
				require.Equal(t, "handler.gateway.messages", obj["component"], "msg=%s", msg)
			}

			accessObj, ok := seenMsgs["http request completed"]
			require.True(t, ok, "expected http request completed access log")
			require.Equal(t, "rid-handler-test-1", accessObj["request_id"])
			require.Equal(t, respClientReqID, accessObj["client_request_id"])
			require.Equal(t, "http.access", accessObj["component"])

			// Verify ops_system_logs sink receives exact handler component extraction.
			var foundCellWarn *logger.LogEvent
			for _, ev := range events {
				if ev != nil && ev.Message == "gateway.cell_segment_error" {
					foundCellWarn = ev
					break
				}
			}
			require.NotNil(t, foundCellWarn)
			require.Equal(t, "handler.gateway.messages", foundCellWarn.Fields["component"])
			require.Equal(t, respClientReqID, foundCellWarn.Fields["client_request_id"])
			require.Equal(t, "rid-handler-test-1", foundCellWarn.Fields["request_id"])
		})
	}
}
