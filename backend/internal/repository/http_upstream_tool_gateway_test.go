//go:build unit

package repository

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestToolGatewayProfilePoolSizingAndBounds(t *testing.T) {
	cases := []struct {
		name               string
		cfg                *config.Config
		accountConcurrency int
		wantMaxConns       int
		wantHeaderTimeout  time.Duration
	}{
		{
			name:               "nil_config_uses_floor_and_1900s_header_timeout",
			cfg:                nil,
			accountConcurrency: 3,
			wantMaxConns:       32,
			wantHeaderTimeout:  1900 * time.Second,
		},
		{
			name: "zero_global_max_conns_never_clamps_to_zero_and_caps_at_240",
			cfg: &config.Config{
				Gateway: config.GatewayConfig{
					ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
					MaxConnsPerHost:         0,
					ResponseHeaderTimeout:   300,
				},
			},
			accountConcurrency: 36,
			wantMaxConns:       36,
			wantHeaderTimeout:  1900 * time.Second,
		},
		{
			name: "zero_global_max_conns_clamps_oversized_scope_budget_to_240",
			cfg: &config.Config{
				Gateway: config.GatewayConfig{
					ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
					MaxConnsPerHost:         0,
					ResponseHeaderTimeout:   600,
				},
			},
			accountConcurrency: 256,
			wantMaxConns:       240,
			wantHeaderTimeout:  1900 * time.Second,
		},
		{
			name: "positive_global_max_conns_caps_pool_when_smaller_than_requested",
			cfg: &config.Config{
				Gateway: config.GatewayConfig{
					ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
					MaxConnsPerHost:         20,
					ResponseHeaderTimeout:   600,
				},
			},
			accountConcurrency: 36,
			wantMaxConns:       20,
			wantHeaderTimeout:  1900 * time.Second,
		},
		{
			name: "positive_global_max_conns_allows_synced_scope_budget_up_to_cap",
			cfg: &config.Config{
				Gateway: config.GatewayConfig{
					ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
					MaxConnsPerHost:         1024,
					ResponseHeaderTimeout:   600,
				},
			},
			accountConcurrency: 36,
			wantMaxConns:       36,
			wantHeaderTimeout:  1900 * time.Second,
		},
		{
			name: "explicit_configured_header_timeout_above_1900s_is_honored",
			cfg: &config.Config{
				Gateway: config.GatewayConfig{
					ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
					MaxConnsPerHost:         1024,
					ResponseHeaderTimeout:   2400,
				},
			},
			accountConcurrency: 36,
			wantMaxConns:       36,
			wantHeaderTimeout:  2400 * time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := NewHTTPUpstream(tc.cfg)
			svc, ok := up.(*httpUpstreamService)
			require.True(t, ok)

			entry, err := svc.getClientEntry("", 101, tc.accountConcurrency, service.HTTPUpstreamProfileToolGateway, false, false)
			require.NoError(t, err)
			transport, ok := entry.client.Transport.(*http.Transport)
			require.True(t, ok)

			require.Equal(t, tc.wantMaxConns, transport.MaxConnsPerHost, "MaxConnsPerHost mismatch")
			require.Greater(t, transport.MaxConnsPerHost, 0, "ToolGateway MaxConnsPerHost must never be zero")
			require.Equal(t, tc.wantHeaderTimeout, transport.ResponseHeaderTimeout, "ResponseHeaderTimeout mismatch")
		})
	}
}

func TestToolGatewayProfileHeaderTimeoutDoesNotCutOffQueuedSubagentOrPostHeaderSSE(t *testing.T) {
	// Simulate a queued 4th-6th subagent whose headers arrive later than the generic
	// gateway ResponseHeaderTimeout (1s here representing generic 300s), followed by
	// SSE body streaming after headers arrive.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(1150 * time.Millisecond):
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, ": keepalive\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
		_, _ = io.WriteString(w, "data: {\"type\":\"message_stop\"}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		Gateway: config.GatewayConfig{
			ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
			MaxConnsPerHost:         1024,
			ResponseHeaderTimeout:   1, // generic gateway timeout is 1s; ToolGateway profile must align to 1900s
		},
	}
	up := NewHTTPUpstream(cfg)

	// Confirm the same generic ResponseHeaderTimeout=1s cuts off default-profile requests
	// whose headers take 1150ms, proving ToolGateway's 1900s alignment is what prevented cutoff.
	defaultCtx, defaultCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer defaultCancel()
	defaultReq, err := http.NewRequestWithContext(defaultCtx, http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(`{}`))
	require.NoError(t, err)
	defaultResp, defaultErr := up.Do(defaultReq, "", 203, 36)
	if defaultResp != nil && defaultResp.Body != nil {
		_ = defaultResp.Body.Close()
	}
	require.Error(t, defaultErr, "default profile must still enforce generic ResponseHeaderTimeout=1s")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = service.WithHTTPUpstreamProfile(ctx, service.HTTPUpstreamProfileToolGateway)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(`{}`))
	require.NoError(t, err)

	resp, err := up.Do(req, "", 202, 36)
	require.NoError(t, err, "ToolGateway profile must not cut off queued subagent at generic ResponseHeaderTimeout")
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(body), ": keepalive")
	require.Contains(t, string(body), "message_stop")
}

func TestToolGatewayProfileConcurrentSubagentRequestsNoHeadOfLineStarvation(t *testing.T) {
	for _, tc := range []struct {
		name            string
		globalMaxConns  int
		wantMaxConns    int
		accountScopes   int
		accountConcur   int
	}{
		{
			name:           "global_max_conns_0_unlimited_clamped_to_240",
			globalMaxConns: 0,
			wantMaxConns:   36,
			accountScopes:  9,
			accountConcur:  3,
		},
		{
			name:           "global_max_conns_1024_positive_cap",
			globalMaxConns: 1024,
			wantMaxConns:   36,
			accountScopes:  9,
			accountConcur:  3,
		},
		{
			name:           "global_max_conns_20_caps_below_36",
			globalMaxConns: 20,
			wantMaxConns:   20,
			accountScopes:  9,
			accountConcur:  3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			releaseSlow := make(chan struct{})
			var releaseOnce sync.Once
			closeReleaseSlow := func() { releaseOnce.Do(func() { close(releaseSlow) }) }
			var slowStarted atomic.Int32
			allThreeSlowStarted := make(chan struct{})

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Test-Kind") == "slow" {
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					if flusher, ok := w.(http.Flusher); ok {
						_, _ = io.WriteString(w, ": thinking\n\n")
						flusher.Flush()
					}
					if slowStarted.Add(1) == 3 {
						close(allThreeSlowStarted)
					}
					select {
					case <-releaseSlow:
					case <-r.Context().Done():
					}
					_, _ = io.WriteString(w, "data: {\"done\":true}\n\n")
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"ok":true}`)
			}))
			defer func() {
				closeReleaseSlow()
				srv.Close()
			}()

			cfg := &config.Config{
				Gateway: config.GatewayConfig{
					ConnectionPoolIsolation: config.ConnectionPoolIsolationAccountProxy,
					MaxConnsPerHost:         tc.globalMaxConns,
					ResponseHeaderTimeout:   300,
				},
			}
			up := NewHTTPUpstream(cfg)
			svc, ok := up.(*httpUpstreamService)
			require.True(t, ok)

			acc := &service.Account{
				ID:          303,
				Concurrency: tc.accountConcur,
				Extra: map[string]any{
					"tool_gateway_mode": true,
					"max_scopes":        tc.accountScopes,
				},
			}
			transportConcur := acc.ToolGatewayTransportConcurrency()
			require.Equal(t, 36, transportConcur)

			// Hold 3 active slow streams (simulating main session + 2 deep-thinking subagents).
			var slowWG sync.WaitGroup
			for range 3 {
				slowWG.Add(1)
				go func() {
					defer slowWG.Done()
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					ctx = service.WithHTTPUpstreamProfile(ctx, service.HTTPUpstreamProfileToolGateway)
					req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(`{}`))
					if reqErr != nil {
						return
					}
					req.Header.Set("X-Test-Kind", "slow")
					resp, doErr := up.Do(req, "", acc.ID, transportConcur)
					if doErr == nil && resp != nil {
						_, _ = io.ReadAll(resp.Body)
						_ = resp.Body.Close()
					}
				}()
			}

			select {
			case <-allThreeSlowStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for 3 slow streams to start")
			}

			cacheKey := buildCacheKey(config.ConnectionPoolIsolationAccountProxy, directProxyKey, acc.ID, string(service.HTTPUpstreamProfileToolGateway))
			svc.mu.RLock()
			initialEntry := svc.clients[cacheKey]
			svc.mu.RUnlock()
			require.NotNil(t, initialEntry, "expected cached ToolGateway client entry")
			initialPoolKey := initialEntry.poolKey
			initialTransport, ok := initialEntry.client.Transport.(*http.Transport)
			require.True(t, ok)
			require.Equal(t, tc.wantMaxConns, initialTransport.MaxConnsPerHost)
			require.Equal(t, 1900*time.Second, initialTransport.ResponseHeaderTimeout)

			// While 3 slow streams occupy connections, concurrently fire 4th-7th bound subagents,
			// count_tokens, disconnect_abort, account connectivity probe (/v1/models + /v1/messages),
			// and upstream model sync (/v1/models) on the same account.
			requests := []struct {
				method string
				path   string
			}{
				{http.MethodPost, "/v1/messages"},                  // 4th subagent
				{http.MethodPost, "/v1/messages"},                  // 5th subagent
				{http.MethodPost, "/v1/messages"},                  // 6th subagent
				{http.MethodPost, "/v1/messages"},                  // 7th subagent
				{http.MethodPost, "/v1/messages/count_tokens"},     // count_tokens
				{http.MethodPost, "/v1/messages/disconnect_abort"}, // disconnect_abort
				{http.MethodGet, "/v1/models"},                     // Stage 1 / model sync
				{http.MethodPost, "/v1/messages"},                  // Stage 2 probe
			}
			var burstWG sync.WaitGroup
			errCh := make(chan error, len(requests))
			for _, r := range requests {
				burstWG.Add(1)
				go func(method, path string) {
					defer burstWG.Done()
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					ctx = service.WithHTTPUpstreamProfile(ctx, service.HTTPUpstreamProfileToolGateway)
					var body io.Reader
					if method == http.MethodPost {
						body = strings.NewReader(`{}`)
					}
					req, reqErr := http.NewRequestWithContext(ctx, method, srv.URL+path, body)
					if reqErr != nil {
						errCh <- reqErr
						return
					}
					resp, doErr := up.Do(req, "", acc.ID, acc.ToolGatewayTransportConcurrency())
					if doErr != nil {
						errCh <- fmt.Errorf("%s %s starved: %w", method, path, doErr)
						return
					}
					_, _ = io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						errCh <- fmt.Errorf("%s %s status=%d", method, path, resp.StatusCode)
					}
				}(r.method, r.path)
			}
			burstWG.Wait()
			close(errCh)
			for err := range errCh {
				require.NoError(t, err)
			}

			// Verify zero client pool eviction/recreation churn across interleaved data-plane and admin probes.
			svc.mu.RLock()
			afterEntry := svc.clients[cacheKey]
			svc.mu.RUnlock()
			require.Same(t, initialEntry, afterEntry, "ToolGateway client pool entry must be 100% reused without churn")
			require.Equal(t, initialPoolKey, afterEntry.poolKey)

			closeReleaseSlow()
			slowWG.Wait()
		})
	}
}
