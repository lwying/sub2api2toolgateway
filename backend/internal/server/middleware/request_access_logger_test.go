package middleware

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
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

type testLogSink struct {
	mu     sync.Mutex
	events []*logger.LogEvent
}

func (s *testLogSink) WriteLogEvent(event *logger.LogEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

func (s *testLogSink) list() []*logger.LogEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*logger.LogEvent, len(s.events))
	copy(out, s.events)
	return out
}

func initMiddlewareTestLogger(t *testing.T) *testLogSink {
	return initMiddlewareTestLoggerWithLevel(t, "debug")
}

func initMiddlewareTestLoggerWithLevel(t *testing.T, level string) *testLogSink {
	t.Helper()
	level = strings.TrimSpace(level)
	if level == "" {
		level = "debug"
	}
	if err := logger.Init(logger.InitOptions{
		Level:       level,
		Format:      "json",
		ServiceName: "sub2api",
		Environment: "test",
		Output: logger.OutputOptions{
			ToStdout: false,
			ToFile:   false,
		},
	}); err != nil {
		t.Fatalf("init logger: %v", err)
	}
	sink := &testLogSink{}
	logger.SetSink(sink)
	t.Cleanup(func() {
		logger.SetSink(nil)
	})
	return sink
}

func TestRequestLogger_GenerateAndPropagateRequestID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequestLogger())
	r.GET("/t", func(c *gin.Context) {
		reqID, ok := c.Request.Context().Value(ctxkey.RequestID).(string)
		if !ok || reqID == "" {
			t.Fatalf("request_id missing in context")
		}
		if got := c.Writer.Header().Get(requestIDHeader); got != reqID {
			t.Fatalf("response header request_id mismatch, header=%q ctx=%q", got, reqID)
		}
		c.Status(http.StatusOK)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/t", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	if w.Header().Get(requestIDHeader) == "" {
		t.Fatalf("X-Request-ID should be set")
	}
}

func TestRequestLogger_KeepIncomingRequestID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequestLogger())
	r.GET("/t", func(c *gin.Context) {
		reqID, _ := c.Request.Context().Value(ctxkey.RequestID).(string)
		if reqID != "rid-fixed" {
			t.Fatalf("request_id=%q, want rid-fixed", reqID)
		}
		c.Status(http.StatusOK)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/t", nil)
	req.Header.Set(requestIDHeader, "rid-fixed")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	if got := w.Header().Get(requestIDHeader); got != "rid-fixed" {
		t.Fatalf("header=%q, want rid-fixed", got)
	}
}

func TestRequestLoggerBoundsIncomingRequestID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequestLogger())
	r.GET("/t", func(c *gin.Context) {
		reqID, _ := c.Request.Context().Value(ctxkey.RequestID).(string)
		if len(reqID) != 36 {
			t.Fatalf("request_id length=%d", len(reqID))
		}
		c.Status(http.StatusOK)
	})
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/t", nil)
	req.Header.Set(requestIDHeader, strings.Repeat("r", 1024))
	r.ServeHTTP(w, req)
	if got := len(w.Header().Get(requestIDHeader)); got != 36 {
		t.Fatalf("response request_id length=%d", got)
	}
}

func TestLogger_AccessLogIncludesCoreFields(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sink := initMiddlewareTestLogger(t)

	r := gin.New()
	r.Use(Logger())
	r.Use(func(c *gin.Context) {
		ctx := c.Request.Context()
		ctx = context.WithValue(ctx, ctxkey.AccountID, int64(101))
		ctx = context.WithValue(ctx, ctxkey.Platform, "openai")
		ctx = context.WithValue(ctx, ctxkey.Model, "gpt-5")
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	})
	r.GET("/api/test", func(c *gin.Context) {
		c.Status(http.StatusCreated)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/test", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("status=%d", w.Code)
	}

	events := sink.list()
	if len(events) == 0 {
		t.Fatalf("expected at least one log event")
	}
	found := false
	for _, event := range events {
		if event == nil || event.Message != "http request completed" {
			continue
		}
		found = true
		switch v := event.Fields["status_code"].(type) {
		case int:
			if v != http.StatusCreated {
				t.Fatalf("status_code field mismatch: %v", v)
			}
		case int64:
			if v != int64(http.StatusCreated) {
				t.Fatalf("status_code field mismatch: %v", v)
			}
		default:
			t.Fatalf("status_code type mismatch: %T", v)
		}
		switch v := event.Fields["account_id"].(type) {
		case int64:
			if v != 101 {
				t.Fatalf("account_id field mismatch: %v", v)
			}
		case int:
			if v != 101 {
				t.Fatalf("account_id field mismatch: %v", v)
			}
		default:
			t.Fatalf("account_id type mismatch: %T", v)
		}
		if event.Fields["platform"] != "openai" || event.Fields["model"] != "gpt-5" {
			t.Fatalf("platform/model mismatch: %+v", event.Fields)
		}
	}
	if !found {
		t.Fatalf("access log event not found")
	}
}

func TestLogger_IngressRejectRemainsInStandardAccessLog(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sink := initMiddlewareTestLogger(t)
	r := gin.New()
	r.Use(Logger())
	r.GET("/v1/messages", func(c *gin.Context) {
		MarkIngressRejected(c, IngressRejectInvalidAPIKey)
		c.Status(http.StatusUnauthorized)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/messages", nil)
	r.ServeHTTP(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d", w.Code)
	}
	events := sink.list()
	if len(events) != 1 {
		t.Fatalf("events=%d, want 1", len(events))
	}
	if got := events[0].Fields["ingress_reject_reason"]; got != string(IngressRejectInvalidAPIKey) {
		t.Fatalf("ingress_reject_reason=%v", got)
	}
	if got, _ := events[0].Fields[logger.OpsSystemLogSkipField].(bool); !got {
		t.Fatalf("%s must be true", logger.OpsSystemLogSkipField)
	}
}

func TestLogger_AccessLogUsesForwardedClientIPFromTrustedProxy(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sink := initMiddlewareTestLogger(t)

	r := gin.New()
	if err := r.SetTrustedProxies([]string{"104.23.251.120"}); err != nil {
		t.Fatalf("set trusted proxies: %v", err)
	}
	r.Use(Logger())
	r.GET("/api/test", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/test", nil)
	req.RemoteAddr = "104.23.251.120:443"
	req.Header.Set("X-Forwarded-For", "203.0.113.42")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}

	for _, event := range sink.list() {
		if event == nil || event.Message != "http request completed" {
			continue
		}
		if got := event.Fields["client_ip"]; got != "203.0.113.42" {
			t.Fatalf("client_ip=%q, want real forwarded ip", got)
		}
		return
	}
	t.Fatalf("access log event not found")
}

func TestLogger_HealthPathSkipped(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sink := initMiddlewareTestLogger(t)

	r := gin.New()
	r.Use(Logger())
	r.GET("/health", func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d", w.Code)
	}
	if len(sink.list()) != 0 {
		t.Fatalf("health endpoint should not write access log")
	}
}

func TestLogger_AccessLogDroppedWhenLevelWarn(t *testing.T) {
	gin.SetMode(gin.TestMode)
	sink := initMiddlewareTestLoggerWithLevel(t, "warn")

	r := gin.New()
	r.Use(RequestLogger())
	r.Use(Logger())
	r.GET("/api/test", func(c *gin.Context) {
		c.Status(http.StatusCreated)
	})

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/test", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("status=%d", w.Code)
	}

	events := sink.list()
	for _, event := range events {
		if event != nil && event.Message == "http request completed" {
			t.Fatalf("access log should not be indexed when level=warn: %+v", event)
		}
	}
}

func TestLogger_AttachesRequestIDWithoutDuplicateJSONKeys(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("RequestLogger plus ClientRequestID plus Logger emits single request_id and no duplicate keys", func(t *testing.T) {
		origStdout := os.Stdout
		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		readDone := make(chan []byte, 1)
		go func() {
			b, _ := io.ReadAll(pr)
			readDone <- b
		}()
		os.Stdout = pw
		t.Cleanup(func() {
			os.Stdout = origStdout
			_ = pw.Close()
			_ = pr.Close()
		})

		if err := logger.Init(logger.InitOptions{
			Level:       "info",
			Format:      "json",
			ServiceName: "sub2api",
			Environment: "test",
			Output: logger.OutputOptions{
				ToStdout: true,
				ToFile:   false,
			},
		}); err != nil {
			t.Fatalf("init logger: %v", err)
		}
		sink := &testLogSink{}
		logger.SetSink(sink)
		t.Cleanup(func() {
			logger.SetSink(nil)
			os.Stdout = origStdout
			_ = logger.Init(logger.InitOptions{
				Level:       "info",
				Format:      "json",
				ServiceName: "sub2api",
				Environment: "test",
				Output:      logger.OutputOptions{ToStdout: false, ToFile: false},
			})
		})

		r := gin.New()
		r.Use(RequestLogger())
		r.Use(Logger())
		r.Use(ClientRequestID())
		r.POST("/v1/messages", func(c *gin.Context) {
			c.Status(http.StatusOK)
		})

		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		req.Header.Set(requestIDHeader, "rid-corr-999")
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("status=%d", w.Code)
		}
		os.Stdout = origStdout
		// Re-initialize logger before closing pw so the logger drops its reference to pw
		// without calling Sync() (FlushFileBuffers) on a pipe.
		if err := logger.Init(logger.InitOptions{
			Level:       "info",
			Format:      "json",
			ServiceName: "sub2api",
			Environment: "test",
			Output:      logger.OutputOptions{ToStdout: false, ToFile: false},
		}); err != nil {
			t.Fatalf("reset logger: %v", err)
		}
		_ = pw.Close()
		rawBytes := <-readDone

		var found *logger.LogEvent
		for _, ev := range sink.list() {
			if ev != nil && ev.Message == "http request completed" {
				found = ev
				break
			}
		}
		if found == nil {
			t.Fatalf("expected 'http request completed' event")
		}
		if got := found.Fields["request_id"]; got != "rid-corr-999" {
			t.Fatalf("request_id=%v, want rid-corr-999", got)
		}
		if got := found.Fields["component"]; got != "http.access" {
			t.Fatalf("component=%v, want http.access", got)
		}
		wantClientReqID := w.Header().Get(clientRequestIDHeader)
		if got := found.Fields["client_request_id"]; got != wantClientReqID || wantClientReqID == "" {
			t.Fatalf("client_request_id=%v, want %q", got, wantClientReqID)
		}

		var accessLine string
		for _, line := range strings.Split(strings.TrimSpace(string(rawBytes)), "\n") {
			if strings.Contains(line, `"http request completed"`) {
				accessLine = line
				break
			}
		}
		if accessLine == "" {
			t.Fatalf("access log JSON line not found in %q", string(rawBytes))
		}
		for _, key := range []string{`"component":`, `"request_id":`, `"client_request_id":`, `"path":`, `"method":`} {
			if count := strings.Count(accessLine, key); count != 1 {
				t.Fatalf("expected key %s exactly once in JSON access log, got %d in %s", key, count, accessLine)
			}
		}
	})

	t.Run("standalone Logger attaches ctxkey.RequestID when RequestLogger did not run", func(t *testing.T) {
		sink := initMiddlewareTestLogger(t)
		r := gin.New()
		r.Use(func(c *gin.Context) {
			ctx := context.WithValue(c.Request.Context(), ctxkey.RequestID, "rid-standalone-77")
			c.Request = c.Request.WithContext(ctx)
			c.Next()
		})
		r.Use(Logger())
		r.GET("/api/ping", func(c *gin.Context) {
			c.Status(http.StatusOK)
		})

		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/ping", nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("status=%d", w.Code)
		}

		var found *logger.LogEvent
		for _, ev := range sink.list() {
			if ev != nil && ev.Message == "http request completed" {
				found = ev
				break
			}
		}
		if found == nil {
			t.Fatalf("expected 'http request completed' event")
		}
		if got := found.Fields["request_id"]; got != "rid-standalone-77" {
			t.Fatalf("request_id=%v, want rid-standalone-77", got)
		}
	})
}

func assertNoDuplicateJSONKeys(t *testing.T, line string) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewBufferString(line))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		t.Fatalf("decode json token: %v (line=%s)", err, line)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		t.Fatalf("expected JSON object start, got %v (line=%s)", tok, line)
	}
	var walkObject func() map[string]any
	var walkValue func(tok json.Token) any
	walkObject = func() map[string]any {
		obj := make(map[string]any)
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				t.Fatalf("decode key: %v (line=%s)", err, line)
			}
			key, ok := keyTok.(string)
			if !ok {
				t.Fatalf("expected string key, got %T (line=%s)", keyTok, line)
			}
			if _, dup := obj[key]; dup {
				t.Fatalf("duplicate JSON key %q in log line: %s", key, line)
			}
			valTok, err := dec.Token()
			if err != nil {
				t.Fatalf("decode val for %q: %v (line=%s)", key, err, line)
			}
			obj[key] = walkValue(valTok)
		}
		if endTok, err := dec.Token(); err != nil || endTok != json.Delim('}') {
			t.Fatalf("expected object end, got %v err=%v (line=%s)", endTok, err, line)
		}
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
					if err != nil {
						t.Fatalf("decode array elem: %v (line=%s)", err, line)
					}
					arr = append(arr, walkValue(elemTok))
				}
				if endTok, err := dec.Token(); err != nil || endTok != json.Delim(']') {
					t.Fatalf("expected array end, got %v err=%v (line=%s)", endTok, err, line)
				}
				return arr
			}
		}
		return tok
	}
	return walkObject()
}

func TestRequestLoggerClientRequestID_ZeroDuplicateJSONKeysAndInvalidRegeneration(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cases := []struct {
		name           string
		preExistingCID string
		wantPreserved  bool
	}{
		{name: "generated fresh client_request_id", preExistingCID: "", wantPreserved: false},
		{name: "invalid pre-existing client_request_id regenerated", preExistingCID: strings.Repeat("z", 200), wantPreserved: false},
		{name: "valid pre-existing client_request_id preserved", preExistingCID: "valid-client-req-42", wantPreserved: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			origStdout := os.Stdout
			pr, pw, err := os.Pipe()
			if err != nil {
				t.Fatalf("os.Pipe: %v", err)
			}
			readDone := make(chan []byte, 1)
			go func() {
				b, _ := io.ReadAll(pr)
				readDone <- b
			}()
			os.Stdout = pw
			t.Cleanup(func() {
				os.Stdout = origStdout
				_ = pw.Close()
				_ = pr.Close()
				logger.SetSink(nil)
				_ = logger.Init(logger.InitOptions{
					Level:       "info",
					Format:      "json",
					ServiceName: "sub2api",
					Environment: "test",
					Output:      logger.OutputOptions{ToStdout: false, ToFile: false},
				})
			})

			if err := logger.Init(logger.InitOptions{
				Level:       "info",
				Format:      "json",
				ServiceName: "sub2api",
				Environment: "test",
				Output:      logger.OutputOptions{ToStdout: true, ToFile: false},
			}); err != nil {
				t.Fatalf("init logger: %v", err)
			}
			sink := &testLogSink{}
			logger.SetSink(sink)

			r := gin.New()
			r.Use(RequestLogger())
			r.Use(Logger())
			r.Use(ClientRequestID())
			r.POST("/v1/messages", func(c *gin.Context) {
				logger.FromContext(c.Request.Context()).Info("middleware.direct_log")
				logger.FromContext(c.Request.Context()).With(
					zap.String("component", "service.direct_dup"),
					zap.String("path", "/override-path"),
					zap.String("request_id", "override-rid"),
					zap.String("service", "override-svc"),
				).Info(
					"middleware.direct_dup_fields",
					zap.String("component", "service.direct_dup_second"),
					zap.String("path", "/override-path-2"),
					zap.String("client_request_id", "override-cid"),
				)
				logger.FromContext(c.Request.Context()).With(zap.String("component", "handler.gateway.messages")).Info("handler.component_log")
				c.Status(http.StatusOK)
			})

			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			req.Header.Set(requestIDHeader, "rid-mw-101")
			if tc.preExistingCID != "" {
				req = req.WithContext(context.WithValue(req.Context(), ctxkey.ClientRequestID, tc.preExistingCID))
			}
			r.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("status=%d", w.Code)
			}

			os.Stdout = origStdout
			if err := logger.Init(logger.InitOptions{
				Level:       "info",
				Format:      "json",
				ServiceName: "sub2api",
				Environment: "test",
				Output:      logger.OutputOptions{ToStdout: false, ToFile: false},
			}); err != nil {
				t.Fatalf("reset logger: %v", err)
			}
			_ = pw.Close()
			rawBytes := <-readDone

			wantCID := w.Header().Get(clientRequestIDHeader)
			if wantCID == "" {
				t.Fatalf("expected non-empty %s header", clientRequestIDHeader)
			}
			if tc.wantPreserved {
				if wantCID != tc.preExistingCID {
					t.Fatalf("client_request_id=%q, want %q", wantCID, tc.preExistingCID)
				}
			} else if len(wantCID) != 36 || wantCID == tc.preExistingCID {
				t.Fatalf("expected regenerated UUID client_request_id, got %q", wantCID)
			}

			objs := make(map[string]map[string]any)
			for _, line := range strings.Split(strings.TrimSpace(string(rawBytes)), "\n") {
				line = strings.TrimSpace(line)
				if line == "" {
					continue
				}
				obj := assertNoDuplicateJSONKeys(t, line)
				if msg, _ := obj["msg"].(string); msg != "" {
					objs[msg] = obj
				}
			}

			for _, msg := range []string{"middleware.direct_log", "middleware.direct_dup_fields", "handler.component_log", "http request completed"} {
				obj, ok := objs[msg]
				if !ok {
					t.Fatalf("missing log %q in output:\n%s", msg, string(rawBytes))
				}
				if got := obj["request_id"]; got != "rid-mw-101" {
					t.Fatalf("%s request_id=%v, want rid-mw-101", msg, got)
				}
				if got := obj["client_request_id"]; got != wantCID {
					t.Fatalf("%s client_request_id=%v, want %q", msg, got, wantCID)
				}
			}
			if got := objs["middleware.direct_dup_fields"]["path"]; got != "/v1/messages" {
				t.Fatalf("middleware.direct_dup_fields path=%v, want /v1/messages", got)
			}
			if got := objs["middleware.direct_dup_fields"]["component"]; got != "service.direct_dup" {
				t.Fatalf("middleware.direct_dup_fields component=%v, want service.direct_dup", got)
			}
			if got := objs["handler.component_log"]["component"]; got != "handler.gateway.messages" {
				t.Fatalf("handler.component_log component=%v, want handler.gateway.messages", got)
			}

			var directEv, handlerEv *logger.LogEvent
			for _, ev := range sink.list() {
				if ev == nil {
					continue
				}
				switch ev.Message {
				case "middleware.direct_log":
					directEv = ev
				case "handler.component_log":
					handlerEv = ev
				}
			}
			if directEv == nil || (directEv.Component != "http" && directEv.Fields["component"] != "http") {
				t.Fatalf("direct middleware log should still carry http component for ops_system_logs, got %+v", directEv)
			}
			if handlerEv == nil || handlerEv.Fields["component"] != "handler.gateway.messages" {
				t.Fatalf("handler log should carry handler.gateway.messages component for ops_system_logs, got %+v", handlerEv)
			}
		})
	}
}
