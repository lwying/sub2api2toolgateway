//go:build unit

package middleware

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func newClientOSMiddlewareRouter(group *service.Group, downstreamBody *[]byte, downstreamCalled *bool, detectedOS *string) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	auth := func(c *gin.Context) {
		gid := int64(1)
		c.Set(string(ContextKeyAPIKey), &service.APIKey{
			ID:      10,
			UserID:  20,
			GroupID: &gid,
			Group:   group,
		})
		c.Next()
	}
	handler := func(c *gin.Context) {
		if downstreamCalled != nil {
			*downstreamCalled = true
		}
		if detectedOS != nil {
			v, _ := service.ClientOSFromContext(c.Request.Context())
			*detectedOS = v
		}
		if downstreamBody != nil && c.Request.Body != nil {
			b, _ := io.ReadAll(c.Request.Body)
			*downstreamBody = b
		}
		c.JSON(http.StatusOK, gin.H{"ok": true})
	}
	r.POST("/v1/messages", auth, GroupClientOS(), handler)
	r.POST("/v1/responses", auth, GroupClientOS(), handler)
	r.GET("/v1beta/models", auth, GroupClientOS(), handler)
	return r
}

func TestGroupClientOSMiddleware_UnrestrictedAllowsAll(t *testing.T) {
	group := &service.Group{ID: 1, Platform: service.PlatformAnthropic, Status: service.StatusActive, Hydrated: true}
	for _, tc := range []struct {
		name      string
		stainless string
		ua        string
	}{
		{"windows", "Windows", ""},
		{"macos", "MacOS", ""},
		{"linux", "Linux", ""},
		{"missing headers", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			r := newClientOSMiddlewareRouter(group, nil, &called, nil)
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-6"}`))
			if tc.stainless != "" {
				req.Header.Set("X-Stainless-OS", tc.stainless)
			}
			if tc.ua != "" {
				req.Header.Set("User-Agent", tc.ua)
			}
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			require.Equal(t, http.StatusOK, w.Code)
			require.True(t, called)
		})
	}
}

func TestGroupClientOSMiddleware_WindowsOnlyEnforcement(t *testing.T) {
	group := &service.Group{
		ID:              1,
		Platform:        service.PlatformAnthropic,
		Status:          service.StatusActive,
		Hydrated:        true,
		AllowedClientOS: []string{service.ClientOSWindows},
	}

	t.Run("allows X-Stainless-OS Windows", func(t *testing.T) {
		called := false
		var osInCtx string
		r := newClientOSMiddlewareRouter(group, nil, &called, &osInCtx)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-6"}`))
		req.Header.Set("X-Stainless-OS", "Windows")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
		require.True(t, called)
		require.Equal(t, service.ClientOSWindows, osInCtx)
	})

	t.Run("allows User-Agent Windows fallback", func(t *testing.T) {
		called := false
		r := newClientOSMiddlewareRouter(group, nil, &called, nil)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-6"}`))
		req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
		require.True(t, called)
	})

	t.Run("allows body Platform win32 fallback without mutating body", func(t *testing.T) {
		rawBody := `{"model":"claude-sonnet-4-6","system":"<system-reminder>\nPlatform: win32\n</system-reminder>"}`
		called := false
		var gotBody []byte
		r := newClientOSMiddlewareRouter(group, &gotBody, &called, nil)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(rawBody))
		req.Header.Set("User-Agent", "claude-cli/2.1.7 (external, cli)")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
		require.True(t, called)
		require.True(t, bytes.Equal([]byte(rawBody), gotBody), "middleware must preserve raw request body bytes")
	})

	t.Run("rejects macOS, Linux, missing headers, mobile UA, and conflicting unrecognized X-Stainless-OS with 403", func(t *testing.T) {
		cases := []struct {
			name      string
			stainless string
			ua        string
			body      string
		}{
			{"macos header", "MacOS", "", `{"model":"claude-sonnet-4-6"}`},
			{"linux header", "Linux", "", `{"model":"claude-sonnet-4-6"}`},
			{"missing headers", "", "", `{"model":"claude-sonnet-4-6"}`},
			{"mobile ios ua", "", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X)", `{"model":"claude-sonnet-4-6"}`},
			{"mobile android ua", "", "Mozilla/5.0 (Linux; Android 14; Pixel 8)", `{"model":"claude-sonnet-4-6"}`},
			{"conflicting unrecognized stainless header", "FreeBSD", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", `{"system":"Platform: win32\n"}`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				called := false
				r := newClientOSMiddlewareRouter(group, nil, &called, nil)
				req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(tc.body))
				if tc.stainless != "" {
					req.Header.Set("X-Stainless-OS", tc.stainless)
				}
				if tc.ua != "" {
					req.Header.Set("User-Agent", tc.ua)
				}
				w := httptest.NewRecorder()
				r.ServeHTTP(w, req)
				require.Equal(t, http.StatusForbidden, w.Code, "body=%s", w.Body.String())
				require.False(t, called, "must reject before downstream handler")
				require.Contains(t, w.Body.String(), "permission_error")
				require.Contains(t, w.Body.String(), "operating system")
			})
		}
	})
}

func TestGroupClientOSMiddleware_MacOSOnlyAndMultiOSAndProtocols(t *testing.T) {
	macGroup := &service.Group{
		ID:              2,
		Platform:        service.PlatformOpenAI,
		Status:          service.StatusActive,
		Hydrated:        true,
		AllowedClientOS: []string{service.ClientOSMacOS},
	}

	t.Run("macOS-only allows Darwin, UA, and body darwin, rejects Windows and Linux", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			stainless string
			ua        string
			body      string
			wantCode  int
		}{
			{"stainless MacOS", "MacOS", "", `{}`, http.StatusOK},
			{"stainless Darwin", "Darwin", "", `{}`, http.StatusOK},
			{"UA macOS", "", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)", `{}`, http.StatusOK},
			{"body darwin", "", "claude-cli/2.1.7", `{"system":"Platform: darwin\n"}`, http.StatusOK},
			{"windows rejected", "Windows", "", `{}`, http.StatusForbidden},
			{"linux rejected", "Linux", "", `{}`, http.StatusForbidden},
			{"missing rejected", "", "", `{}`, http.StatusForbidden},
		} {
			t.Run(tc.name, func(t *testing.T) {
				called := false
				r := newClientOSMiddlewareRouter(macGroup, nil, &called, nil)
				req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(tc.body))
				if tc.stainless != "" {
					req.Header.Set("X-Stainless-OS", tc.stainless)
				}
				if tc.ua != "" {
					req.Header.Set("User-Agent", tc.ua)
				}
				w := httptest.NewRecorder()
				r.ServeHTTP(w, req)
				require.Equal(t, tc.wantCode, w.Code, w.Body.String())
				require.Equal(t, tc.wantCode == http.StatusOK, called)
			})
		}
	})

	t.Run("multi-OS windows+macos allows both and rejects linux", func(t *testing.T) {
		multiGroup := &service.Group{
			ID:              3,
			Platform:        service.PlatformGemini,
			Status:          service.StatusActive,
			Hydrated:        true,
			AllowedClientOS: []string{service.ClientOSMacOS, service.ClientOSWindows},
		}
		for _, tc := range []struct {
			osHeader string
			wantCode int
		}{
			{"Windows", http.StatusOK},
			{"MacOS", http.StatusOK},
			{"Linux", http.StatusForbidden},
		} {
			called := false
			r := newClientOSMiddlewareRouter(multiGroup, nil, &called, nil)
			req := httptest.NewRequest(http.MethodGet, "/v1beta/models", nil)
			req.Header.Set("X-Stainless-OS", tc.osHeader)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			require.Equal(t, tc.wantCode, w.Code, w.Body.String())
			require.Equal(t, tc.wantCode == http.StatusOK, called)
			if tc.wantCode == http.StatusForbidden {
				require.Contains(t, w.Body.String(), "PERMISSION_DENIED")
			}
		}
	})
}
