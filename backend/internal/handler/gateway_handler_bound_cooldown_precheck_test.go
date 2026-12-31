//go:build unit

package handler

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/securityaudit"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func postMessagesWithGinContext(
	f cellGatewayFixture,
	path string,
	body string,
	sessionID string,
	userID int64,
) (*httptest.ResponseRecorder, *gin.Context) {
	f.syncAccount()
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	c.Request.Header = http.Header{
		"Content-Type":             {"application/json"},
		"Authorization":            {"Bearer customer"},
		"X-Api-Key":                {"customer"},
		"X-Claude-Code-Session-Id": {sessionID},
		"Anthropic-Version":        {"2023-06-01"},
	}
	keyCopy := *f.key
	if userID > 0 {
		keyCopy.UserID = userID
	}
	c.Set(string(middleware.ContextKeyAPIKey), &keyCopy)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: keyCopy.UserID, Concurrency: 1})
	if strings.HasPrefix(path, "/v1/messages/count_tokens") {
		f.handler.CountTokens(c)
	} else {
		f.handler.Messages(c)
	}
	return w, c
}

func TestBoundCellCooldownFastRejectsBeforeSecurityAudit(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("bound session in hard rate_limited cooldown skips external moderation", func(t *testing.T) {
		var upstreamCalls atomic.Int32
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			upstreamCalls.Add(1)
			return nil, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		f.account.Extra["upstream_health"] = map[string]any{
			"state": "rate_limited",
			"until": time.Now().Add(10 * time.Minute).Format(time.RFC3339Nano),
		}
		f.syncAccount()
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-rate-limited", f.account.ID)

		w, c := postMessagesWithGinContext(f, "/v1/messages", cellRequest, "bound-rate-limited", f.key.UserID)
		require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), cellgateway.ClientRateLimitMessage)
		require.NotEmpty(t, w.Header().Get("Retry-After"))
		require.Zero(t, engine.evaluates.Load(), "bound rate_limited cooldown must fast-reject before external moderation")
		require.Zero(t, upstreamCalls.Load())
		gotAccID, _ := c.Get(opsAccountIDKey)
		require.Equal(t, f.account.ID, gotAccID)
	})

	t.Run("bound session above account_scheduling_threshold skips external moderation even on tool_result", func(t *testing.T) {
		var upstreamCalls atomic.Int32
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			upstreamCalls.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
			}, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		now := time.Now().UTC()
		resetAt := now.Add(20 * time.Minute)
		f.account.Extra["auth_mode"] = "login"
		f.account.Credentials["account_scheduling_threshold"] = 90
		f.account.Extra["quota_snapshot"] = map[string]any{
			"windows": []any{
				map[string]any{
					"kind":        "five_hour",
					"utilization": 95.0,
					"freshness":   "fresh",
					"observed_at": now.Format(time.RFC3339Nano),
					"resets_at":   resetAt.Format(time.RFC3339Nano),
				},
			},
		}
		f.syncAccount()
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-threshold", f.account.ID)

		toolResultBody := `{"model":"claude-sonnet-4.5","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}]}`
		w, c := postMessagesWithGinContext(f, "/v1/messages", toolResultBody, "bound-threshold", f.key.UserID)
		require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), cellgateway.ClientRateLimitMessage)
		require.NotEmpty(t, w.Header().Get("Retry-After"))
		require.Zero(t, engine.evaluates.Load(), "zero-penetration account_scheduling_threshold must fast-reject before external moderation")
		require.Zero(t, upstreamCalls.Load())
		require.True(t, service.HasOpsClientBusinessLimited(c))
		require.Equal(t, "account_scheduling_threshold", service.OpsClientBusinessLimitedReason(c))
		gotAccID, _ := c.Get(opsAccountIDKey)
		require.Equal(t, f.account.ID, gotAccID)
	})

	t.Run("bound session in overloaded cooldown skips external moderation and returns 529", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			t.Fatal("overloaded bound cell must not forward upstream")
			return nil, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		f.account.Extra["upstream_health"] = map[string]any{
			"state": "overloaded",
			"until": time.Now().Add(5 * time.Minute).Format(time.RFC3339Nano),
		}
		f.syncAccount()
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-overloaded", f.account.ID)

		w, _ := postMessagesWithGinContext(f, "/v1/messages", cellRequest, "bound-overloaded", f.key.UserID)
		require.Equal(t, 529, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), cellgateway.ClientOverloadedMessage)
		require.NotEmpty(t, w.Header().Get("Retry-After"))
		require.Zero(t, engine.evaluates.Load())
	})

	t.Run("bound tool_result continuation on transient rate_limited cooldown STILL runs security audit", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
			}, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		f.account.Extra["upstream_health"] = map[string]any{
			"state": "rate_limited",
			"until": time.Now().Add(10 * time.Minute).Format(time.RFC3339Nano),
		}
		f.syncAccount()
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-tool-result", f.account.ID)

		toolResultBody := `{"model":"claude-sonnet-4.5","max_tokens":64,"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"}]}]}`
		_, _ = postMessagesWithGinContext(f, "/v1/messages", toolResultBody, "bound-tool-result", f.key.UserID)
		require.Equal(t, int64(1), engine.evaluates.Load(), "tool_result continuation may penetrate transient cooldown and MUST still invoke security_audit")
	})

	t.Run("healthy bound session STILL invokes security_audit", func(t *testing.T) {
		var upstreamCalls atomic.Int32
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			upstreamCalls.Add(1)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":2,"output_tokens":1}}`)),
			}, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-healthy", f.account.ID)

		w, _ := postMessagesWithGinContext(f, "/v1/messages", cellRequest, "bound-healthy", f.key.UserID)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, int64(1), engine.evaluates.Load())
		require.Equal(t, int32(1), upstreamCalls.Load())
	})

	t.Run("unbound new session STILL invokes security_audit even when account is in cooldown", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			t.Fatal("cooling cell must not forward upstream")
			return nil, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		f.account.Extra["upstream_health"] = map[string]any{
			"state": "rate_limited",
			"until": time.Now().Add(10 * time.Minute).Format(time.RFC3339Nano),
		}
		f.syncAccount()

		w, _ := postMessagesWithGinContext(f, "/v1/messages", cellRequest, "brand-new-unbound-session", f.key.UserID)
		require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		require.Equal(t, int64(1), engine.evaluates.Load(), "unbound session must still run security_audit")
	})

	t.Run("cross-user session probing does NOT leak another user's cooldown state and STILL runs security_audit", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			t.Fatal("foreign session must not forward upstream")
			return nil, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		f.account.Extra["upstream_health"] = map[string]any{
			"state": "rate_limited",
			"until": time.Now().Add(10 * time.Minute).Format(time.RFC3339Nano),
		}
		f.syncAccount()
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "user-a-bound-session", f.account.ID)

		// User B probes User A's session ID.
		w, _ := postMessagesWithGinContext(f, "/v1/messages", cellRequest, "user-a-bound-session", f.key.UserID+500)
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "conversation_not_resumable")
		require.Equal(t, int64(1), engine.evaluates.Load(), "cross-user probe must not fast-reject with 429")
	})

	t.Run("streaming bound session in hard cooldown fast-rejects with JSON 429 and Retry-After", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			t.Fatal("cooling bound cell must not forward upstream")
			return nil, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		f.account.Extra["upstream_health"] = map[string]any{
			"state": "rate_limited",
			"until": time.Now().Add(4 * time.Minute).Format(time.RFC3339Nano),
		}
		f.syncAccount()
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-stream-cooldown", f.account.ID)

		streamBody := strings.Replace(cellRequest, `"max_tokens":64`, `"stream":true,"max_tokens":64`, 1)
		w, _ := postMessagesWithGinContext(f, "/v1/messages", streamBody, "bound-stream-cooldown", f.key.UserID)
		require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), cellgateway.ClientRateLimitMessage)
		require.NotEmpty(t, w.Header().Get("Retry-After"))
		require.Zero(t, engine.evaluates.Load())
	})

	t.Run("count_tokens on bound session is unaffected by Messages precheck", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			t.Fatal("cooling bound cell must not forward upstream")
			return nil, nil
		})
		f.account.Extra["upstream_health"] = map[string]any{
			"state": "rate_limited",
			"until": time.Now().Add(4 * time.Minute).Format(time.RFC3339Nano),
		}
		f.syncAccount()
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-count-tokens", f.account.ID)

		w, _ := postMessagesWithGinContext(f, "/v1/messages/count_tokens", cellRequest, "bound-count-tokens", f.key.UserID)
		require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), cellgateway.ClientRateLimitMessage)
	})

	t.Run("invalid capability or retired model on bound cooled-down session runs security_audit and returns 400 before 429", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			t.Fatal("invalid request must not forward upstream")
			return nil, nil
		})
		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		f.account.Extra["upstream_health"] = map[string]any{
			"state": "rate_limited",
			"until": time.Now().Add(10 * time.Minute).Format(time.RFC3339Nano),
		}
		f.syncAccount()
		f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-invalid-cap", f.account.ID)

		// Unsupported thinking.type fails ValidateRequest / ValidateToolGatewayPreSelection with 400.
		invalidBody := `{"model":"claude-sonnet-4.5","max_tokens":64,"thinking":{"type":"bogus_mode"},"messages":[{"role":"user","content":"hello"}]}`
		w, _ := postMessagesWithGinContext(f, "/v1/messages", invalidBody, "bound-invalid-cap", f.key.UserID)
		require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "invalid_request_error")
		require.Equal(t, int64(1), engine.evaluates.Load(), "invalid request must fall through to security_audit and return 400, not 429")
	})

	t.Run("OpsErrorLoggerMiddleware persists fast-rejected 429 and 529 ops_error_logs and strips outbound X-AGW headers", func(t *testing.T) {
		for _, tc := range []struct {
			name             string
			setupAcc         func(*service.Account)
			wantStatus       int
			wantBusinessLim  bool
			wantErrSubstring string
		}{
			{
				name: "threshold_429",
				setupAcc: func(acc *service.Account) {
					now := time.Now().UTC()
					acc.Extra["auth_mode"] = "login"
					acc.Credentials["account_scheduling_threshold"] = 90
					acc.Extra["quota_snapshot"] = map[string]any{
						"windows": []any{
							map[string]any{
								"kind":        "five_hour",
								"utilization": 97.0,
								"freshness":   "fresh",
								"observed_at": now.Format(time.RFC3339Nano),
								"resets_at":   now.Add(15 * time.Minute).Format(time.RFC3339Nano),
							},
						},
					}
				},
				wantStatus:       http.StatusTooManyRequests,
				wantBusinessLim:  true,
				wantErrSubstring: cellgateway.ClientRateLimitMessage,
			},
			{
				name: "overloaded_529",
				setupAcc: func(acc *service.Account) {
					acc.Extra["upstream_health"] = map[string]any{
						"state": "overloaded",
						"until": time.Now().Add(5 * time.Minute).Format(time.RFC3339Nano),
					}
				},
				wantStatus:       529,
				wantBusinessLim:  false,
				wantErrSubstring: cellgateway.ClientOverloadedMessage,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				setupOpsErrorLogTestQueue(t, 4)
				settings := &ingressRejectSettingRepo{}
				repo := &ingressRejectOpsRepo{}
				opsSvc := service.NewOpsService(repo, settings, nil, nil, nil, nil, nil, nil, nil, nil, nil)

				f := cellGateway(t, func(*http.Request) (*http.Response, error) {
					t.Fatal("cooled-down bound cell must not forward upstream")
					return nil, nil
				})
				engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
				f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)
				tc.setupAcc(f.account)
				f.syncAccount()
				f.ledger.SeedSessionBinding(f.key.Group.ID, f.key.UserID, "bound-ops-"+tc.name, f.account.ID)

				r := gin.New()
				r.Use(middleware.RequestLogger())
				r.Use(middleware.ClientRequestID())
				r.Use(OpsErrorLoggerMiddleware(opsSvc))
				r.POST("/v1/messages", func(c *gin.Context) {
					// Pre-seed a spoofed/internal X-AGW header on ResponseWriter to prove stripping on fast-reject.
					c.Writer.Header().Set("X-AGW-Internal-Debug", "must-be-stripped")
					c.Set(string(middleware.ContextKeyAPIKey), f.key)
					c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: f.key.UserID, Concurrency: 1})
					f.handler.Messages(c)
				})

				w := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(cellRequest))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Anthropic-Version", "2023-06-01")
				req.Header.Set("X-Claude-Code-Session-Id", "bound-ops-"+tc.name)
				r.ServeHTTP(w, req)

				require.Equal(t, tc.wantStatus, w.Code, w.Body.String())
				require.Contains(t, w.Body.String(), tc.wantErrSubstring)
				require.NotEmpty(t, w.Header().Get("Retry-After"))
				require.Empty(t, w.Header().Get("X-AGW-Internal-Debug"), "outbound X-AGW-* headers must be stripped on fast-reject")
				require.Zero(t, engine.evaluates.Load(), "fast-reject must skip external moderation")

				select {
				case job := <-opsErrorLogQueue:
					require.NotNil(t, job.entry)
					require.Equal(t, tc.wantStatus, job.entry.StatusCode)
					require.NotNil(t, job.entry.AccountID)
					require.Equal(t, f.account.ID, *job.entry.AccountID)
					require.Equal(t, tc.wantBusinessLim, job.entry.IsBusinessLimited)
				default:
					t.Fatalf("expected ops_error_logs entry to be enqueued for status %d", tc.wantStatus)
				}
			})
		}
	})

	t.Run("ordinary non-Cell group still invokes security_audit", func(t *testing.T) {
		f := cellGateway(t, func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"type":"message","stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)),
			}, nil
		})
		// Replace ledger with an empty ordinary ledger (GroupModeOrdinary).
		emptyLedger := cellgateway.NewMemCellLedgerAdapter()
		f.handler.gatewayService.SetCellLedger(emptyLedger)
		f.handler.SetCellGateway(cellgateway.New(f.handler.cfg, emptyLedger, nil))
		f.ledger = nil

		engine := &turnCountingEngine{mode: securityaudit.ModeBlocking}
		f.handler.securityAuditCoordinator = securityaudit.NewCoordinator(nil, engine)

		_, _ = postMessagesWithGinContext(f, "/v1/messages", cellRequest, "ordinary-group-session", f.key.UserID)
		require.Equal(t, int64(1), engine.evaluates.Load(), "ordinary non-Cell group must always invoke security_audit")
	})
}
