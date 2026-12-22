//go:build unit

package admin_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/pkg/secretbox"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type c56T04AdminServiceStub struct {
	service.AdminService
	accounts map[int64]*service.Account
	proxies  map[int64]*service.Proxy
}

func (s *c56T04AdminServiceStub) GetAccount(_ context.Context, id int64) (*service.Account, error) {
	acc, ok := s.accounts[id]
	if !ok {
		return nil, service.ErrAccountNotFound
	}
	return acc, nil
}

func (s *c56T04AdminServiceStub) GetProxy(_ context.Context, id int64) (*service.Proxy, error) {
	p, ok := s.proxies[id]
	if !ok {
		return nil, service.ErrProxyNotFound
	}
	return p, nil
}

type c56T04AccountRepoStub struct {
	service.AccountRepository
	mu       sync.Mutex
	accounts map[int64]*service.Account
}

func (r *c56T04AccountRepoStub) GetByID(_ context.Context, id int64) (*service.Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	acc, ok := r.accounts[id]
	if !ok {
		return nil, service.ErrAccountNotFound
	}
	return acc, nil
}

func (r *c56T04AccountRepoStub) UpdateExtra(_ context.Context, id int64, updates map[string]any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	acc, ok := r.accounts[id]
	if !ok {
		return service.ErrAccountNotFound
	}
	if acc.Extra == nil {
		acc.Extra = make(map[string]any)
	}
	for k, v := range updates {
		acc.Extra[k] = v
	}
	return nil
}

func (r *c56T04AccountRepoStub) UpdateUpstreamBillingProbeSnapshot(
	_ context.Context,
	account *service.Account,
	snapshot *service.UpstreamBillingProbeSnapshot,
	_ *float64,
	_ service.BillingGroupInfo,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if acc, ok := r.accounts[account.ID]; ok {
		if acc.Extra == nil {
			acc.Extra = make(map[string]any)
		}
		acc.Extra[service.UpstreamBillingProbeExtraKey] = snapshot
	}
	return nil
}

func (r *c56T04AccountRepoStub) FindByExtraField(_ context.Context, key string, value any) ([]service.Account, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]service.Account, 0)
	for _, acc := range r.accounts {
		if acc.Extra != nil && acc.Extra[key] == value {
			out = append(out, *acc)
		}
	}
	return out, nil
}

// startSelfSignedCellServer creates an HTTPS httptest server with a dedicated
// self-signed CA cert written to a temp file (untrusted by system roots).
func startSelfSignedCellServer(t *testing.T, handler http.Handler) (*httptest.Server, string) {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "C56-T04-Test-CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	require.NoError(t, err)

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(t.TempDir(), "toolgateway-ca.pem")
	require.NoError(t, os.WriteFile(caFile, caPEM, 0o600))

	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{srvDER, caDER},
			PrivateKey:  srvKey,
		}},
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, caFile
}

// startConnectProxy launches a real HTTP CONNECT proxy server on 127.0.0.1 and
// counts how many CONNECT tunnels are opened through it.
func startConnectProxy(t *testing.T) (*service.Proxy, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			http.Error(w, "only CONNECT supported", http.StatusMethodNotAllowed)
			return
		}
		hits.Add(1)
		dst, err := net.DialTimeout("tcp", r.Host, 5*time.Second)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			_ = dst.Close()
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		clientConn, _, err := hj.Hijack()
		if err != nil {
			_ = dst.Close()
			return
		}
		_, _ = clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		go func() {
			_, _ = io.Copy(dst, clientConn)
			_ = dst.Close()
		}()
		go func() {
			_, _ = io.Copy(clientConn, dst)
			_ = clientConn.Close()
		}()
	}))
	t.Cleanup(srv.Close)

	parsed, err := url.Parse(srv.URL)
	require.NoError(t, err)
	host, portStr, err := net.SplitHostPort(parsed.Host)
	require.NoError(t, err)
	var port int
	for _, ch := range portStr {
		port = port*10 + int(ch-'0')
	}
	return &service.Proxy{
		ID:       7,
		Name:     "cell-proxy",
		Protocol: "http",
		Host:     host,
		Port:     port,
	}, &hits
}

func newC56T04Config(caFile string) *config.Config {
	cfg := &config.Config{}
	cfg.Totp.EncryptionKey = strings.Repeat("0123456789abcdef", 4)
	cfg.Totp.EncryptionKeyConfigured = true
	cfg.Gateway.ToolGatewayCAFile = caFile
	cfg.Security.URLAllowlist.Enabled = true
	cfg.Security.URLAllowlist.AllowPrivateHosts = true
	cfg.Security.URLAllowlist.UpstreamHosts = []string{"127.0.0.1"}
	cfg.Security.URLAllowlist.AllowInsecureHTTP = false
	return cfg
}

func sealCellAccount(
	t *testing.T,
	cfg *config.Config,
	id int64,
	baseURL, cellID, plaintextKey, authMode, subType string,
	proxy *service.Proxy,
) (*service.Account, string) {
	t.Helper()
	box, err := secretbox.New(cfg.Totp.EncryptionKey)
	require.NoError(t, err)
	ciphertext, err := box.Encrypt(plaintextKey)
	require.NoError(t, err)
	digest := cellgateway.ComputeTargetDigestHex(baseURL, cellID, plaintextKey)

	acc := &service.Account{
		ID:          id,
		Name:        "sealed-cell",
		Platform:    service.PlatformAnthropic,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 2,
		Credentials: map[string]any{
			"base_url":            baseURL,
			"cell_key_ciphertext": ciphertext,
			"cell_target_digest":  digest,
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           cellID,
			"auth_mode":         authMode,
			"subscription_type": subType,
		},
	}
	if proxy != nil {
		pid := proxy.ID
		acc.ProxyID = &pid
		acc.Proxy = proxy
	}
	return acc, ciphertext
}

func setupC56T04Router(
	cfg *config.Config,
	accounts map[int64]*service.Account,
	proxies map[int64]*service.Proxy,
) (*gin.Engine, *c56T04AccountRepoStub, *service.UpstreamBillingProbeService) {
	gin.SetMode(gin.TestMode)
	repo := &c56T04AccountRepoStub{accounts: accounts}
	adminSvc := &c56T04AdminServiceStub{accounts: accounts, proxies: proxies}
	httpUpstream := repository.NewHTTPUpstream(cfg)
	testSvc := service.NewAccountTestService(repo, nil, nil, nil, nil, httpUpstream, cfg, nil)
	probeSvc := service.NewUpstreamBillingProbeService(repo, testSvc, nil)

	h := admin.NewAccountHandler(adminSvc, nil, nil, nil, nil, nil, nil, nil, testSvc, nil, nil, nil, nil, nil)
	h.SetUpstreamBillingProbeService(probeSvc)

	r := gin.New()
	r.POST("/api/v1/admin/accounts/:id/models/sync-upstream", h.SyncUpstreamModels)
	r.POST("/api/v1/admin/accounts/models/sync-upstream-preview", h.SyncUpstreamModelsPreview)
	r.POST("/api/v1/admin/accounts/:id/test", h.Test)
	r.PUT("/api/v1/admin/accounts/:id/upstream-billing-probe", h.SetUpstreamBillingProbeEnabled)
	r.POST("/api/v1/admin/accounts/:id/upstream-billing-probe", h.ProbeUpstreamBilling)
	return r, repo, probeSvc
}

func TestC56T04_SyncUpstreamModels_SavedSealedToolGatewayAccount_RealTLSAndProxy(t *testing.T) {
	const cellSecret = "agw_live_cell_secret_c56_t04_001"
	var modelsHits atomic.Int32
	var gotAuth, gotAPIKey string

	cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" && r.Method == http.MethodGet {
			modelsHits.Add(1)
			gotAuth = r.Header.Get("Authorization")
			gotAPIKey = r.Header.Get("X-Api-Key")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"claude-sonnet-5-5"},{"id":"haiku"},{"id":"sonnet"},{"id":"opus"},{"id":"fable"}]}`))
			return
		}
		http.NotFound(w, r)
	}))
	proxy, proxyHits := startConnectProxy(t)
	cfg := newC56T04Config(caFile)

	acc, ciphertext := sealCellAccount(t, cfg, 101, cellSrv.URL, "cell-sealed-1", cellSecret, "login", "pro", proxy)
	router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{101: acc}, map[int64]*service.Proxy{proxy.ID: proxy})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/101/models/sync-upstream", nil)
	router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code, "body=%s", rec.Body.String())
	require.Equal(t, int32(1), modelsHits.Load())
	require.GreaterOrEqual(t, proxyHits.Load(), int32(1), "must traverse account proxy")
	require.Equal(t, "Bearer "+cellSecret, gotAuth)
	require.Equal(t, cellSecret, gotAPIKey)
	require.NotContains(t, rec.Body.String(), cellSecret)
	require.NotContains(t, rec.Body.String(), ciphertext)

	var resp struct {
		Data service.UpstreamModelCatalog `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Equal(t, "cell_upstream_dynamic", resp.Data.DiscoverySource)
	require.Contains(t, resp.Data.Models, "claude-sonnet-5-6")
	require.Contains(t, resp.Data.Models, "claude-opus-5-6")
	require.Contains(t, resp.Data.Models, "claude-sonnet-5-5")
	require.NotContains(t, resp.Data.Models, "claude-fable-5-2", "Pro login catalog must not expose fable")
	for _, w := range resp.Data.Warnings {
		require.NotEqual(t, service.UpstreamModelMetadataIncompleteCode, w.Code, "must not fail intranet metadata enrichment via models.dev")
		require.NotEqual(t, service.UpstreamModelMetadataPartialCode, w.Code)
	}
}

func TestC56T04_SyncUpstreamModelsPreview_UnsavedToolGatewayWithExtraAndProxy(t *testing.T) {
	const cellSecret = "agw_preview_cell_secret_002"
	var modelsHits atomic.Int32

	cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" && r.Method == http.MethodGet {
			modelsHits.Add(1)
			require.Equal(t, cellSecret, r.Header.Get("X-Api-Key"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"haiku"},{"id":"sonnet"},{"id":"opus"},{"id":"fable"}]}`))
			return
		}
		http.NotFound(w, r)
	}))
	proxy, proxyHits := startConnectProxy(t)
	cfg := newC56T04Config(caFile)
	router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{}, map[int64]*service.Proxy{proxy.ID: proxy})

	body, err := json.Marshal(map[string]any{
		"platform": "anthropic",
		"type":     "apikey",
		"base_url": cellSrv.URL,
		"api_key":  cellSecret,
		"proxy_id": proxy.ID,
		"extra": map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-preview-max",
			"auth_mode":         "login",
			"subscription_type": "max",
		},
	})
	require.NoError(t, err)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/models/sync-upstream-preview", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code, "body=%s", rec.Body.String())
	require.Equal(t, int32(1), modelsHits.Load())
	require.GreaterOrEqual(t, proxyHits.Load(), int32(1), "preview must preload proxy_id")

	var resp struct {
		Data service.UpstreamModelCatalog `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Equal(t, "cell_upstream_dynamic", resp.Data.DiscoverySource)
	require.Contains(t, resp.Data.Models, "claude-opus-5-6")
	require.Contains(t, resp.Data.Models, "claude-fable-5-2", "Max login preview must expand fable models")
}

func TestC56T04_TestToolGatewayConnection_Stage1FailuresAlwaysStreamSSEAndZeroStage2(t *testing.T) {
	const cellSecret = "agw_stage1_fail_secret_003"

	t.Run("stage1_401_emits_sse_error_and_zero_stage2", func(t *testing.T) {
		var stage2Hits atomic.Int32
		cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/models" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":{"message":"invalid cell api key"}}`))
				return
			}
			stage2Hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		cfg := newC56T04Config(caFile)
		acc, ciphertext := sealCellAccount(t, cfg, 201, cellSrv.URL, "cell-s1-401", cellSecret, "login", "pro", nil)
		router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{201: acc}, nil)

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/201/test", bytes.NewBufferString(`{}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)

		require.Contains(t, rec.Header().Get("Content-Type"), "text/event-stream")
		require.Contains(t, rec.Body.String(), `"type":"error"`)
		require.Equal(t, int32(0), stage2Hits.Load())
		require.NotContains(t, rec.Body.String(), cellSecret)
		require.NotContains(t, rec.Body.String(), ciphertext)
	})

	t.Run("stage1_tls_mismatch_emits_sse_error_and_zero_stage2", func(t *testing.T) {
		var stage2Hits atomic.Int32
		cellSrv, _ := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			stage2Hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		cfg := newC56T04Config("") // deliberately omit ToolGatewayCAFile so TLS fails
		acc, ciphertext := sealCellAccount(t, cfg, 202, cellSrv.URL, "cell-s1-tls", cellSecret, "login", "pro", nil)
		router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{202: acc}, nil)

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/202/test", bytes.NewBufferString(`{}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)

		require.Contains(t, rec.Header().Get("Content-Type"), "text/event-stream")
		require.Contains(t, rec.Body.String(), `"type":"error"`)
		require.Equal(t, int32(0), stage2Hits.Load())
		require.NotContains(t, rec.Body.String(), cellSecret)
		require.NotContains(t, rec.Body.String(), ciphertext)
	})

	t.Run("stage1_explicit_unsupported_model_emits_sse_error_and_zero_stage2", func(t *testing.T) {
		var stage2Hits atomic.Int32
		cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/models" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"data":[{"id":"claude-sonnet-5-6"}]}`))
				return
			}
			stage2Hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		cfg := newC56T04Config(caFile)
		acc, _ := sealCellAccount(t, cfg, 203, cellSrv.URL, "cell-s1-model", cellSecret, "login", "pro", nil)
		router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{203: acc}, nil)

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/203/test", bytes.NewBufferString(`{"model_id":"claude-opus-5-6"}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)

		require.Contains(t, rec.Header().Get("Content-Type"), "text/event-stream")
		require.Contains(t, rec.Body.String(), `"type":"error"`)
		require.Equal(t, int32(0), stage2Hits.Load(), "unsupported explicit model must abort in Stage 1 without launching executor")
	})

	t.Run("tampered_digest_emits_sse_error_before_network_and_zero_leak", func(t *testing.T) {
		var anyHits atomic.Int32
		cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			anyHits.Add(1)
		}))
		cfg := newC56T04Config(caFile)
		acc, ciphertext := sealCellAccount(t, cfg, 204, cellSrv.URL, "cell-tamper", cellSecret, "login", "pro", nil)
		acc.Credentials["cell_target_digest"] = strings.Repeat("0", 64)
		router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{204: acc}, nil)

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/204/test", bytes.NewBufferString(`{}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)

		require.Contains(t, rec.Header().Get("Content-Type"), "text/event-stream")
		require.Contains(t, rec.Body.String(), `"type":"error"`)
		require.Equal(t, int32(0), anyHits.Load())
		require.NotContains(t, rec.Body.String(), cellSecret)
		require.NotContains(t, rec.Body.String(), ciphertext)
	})
}

func TestC56T04_TestToolGatewayConnection_TwoStageSuccessAndSingleFlight(t *testing.T) {
	const cellSecret = "agw_two_stage_secret_004"

	stage2Entered := make(chan struct{}, 2)
	releaseStage2 := make(chan struct{})
	var stage1Hits, stage2Hits atomic.Int32
	var mu sync.Mutex
	var capturedHeader http.Header
	var capturedBody map[string]any

	cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			stage1Hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"claude-sonnet-5-5"},{"id":"haiku"},{"id":"sonnet"},{"id":"opus"},{"id":"fable"}]}`))
		case "/v1/messages":
			stage2Hits.Add(1)
			raw, _ := io.ReadAll(r.Body)
			var parsed map[string]any
			_ = json.Unmarshal(raw, &parsed)
			mu.Lock()
			capturedHeader = r.Header.Clone()
			capturedBody = parsed
			mu.Unlock()

			stage2Entered <- struct{}{}
			<-releaseStage2

			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"model\":\"claude-sonnet-5-5\"}}\n\n"))
			_, _ = w.Write([]byte("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n"))
			_, _ = w.Write([]byte("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
		default:
			http.NotFound(w, r)
		}
	}))

	cfg := newC56T04Config(caFile)
	acc, ciphertext := sealCellAccount(t, cfg, 301, cellSrv.URL, "cell-sf-1", cellSecret, "login", "pro", nil)
	router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{301: acc}, nil)

	rec1 := httptest.NewRecorder()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/301/test", bytes.NewBufferString(`{}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec1, req)
	}()

	select {
	case <-stage2Entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first test to enter Stage 2")
	}

	// Second concurrent test for the same account must be blocked by single-flight
	// without launching a second Stage 2 executor request.
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/301/test", bytes.NewBufferString(`{}`))
	req2.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(rec2, req2)

	require.Contains(t, rec2.Header().Get("Content-Type"), "text/event-stream")
	require.Contains(t, rec2.Body.String(), `"type":"error"`)
	require.Equal(t, int32(1), stage2Hits.Load(), "single-flight must prevent concurrent second executor launch")

	close(releaseStage2)
	wg.Wait()

	require.Equal(t, int32(1), stage1Hits.Load())
	require.Equal(t, int32(1), stage2Hits.Load())
	require.Contains(t, rec1.Header().Get("Content-Type"), "text/event-stream")
	require.Contains(t, rec1.Body.String(), `"type":"test_start"`)
	require.Contains(t, rec1.Body.String(), `"text":"OK"`)
	require.Contains(t, rec1.Body.String(), `"type":"test_complete"`)
	require.NotContains(t, rec1.Body.String(), cellSecret)
	require.NotContains(t, rec1.Body.String(), ciphertext)

	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, capturedHeader.Get("X-Claude-Code-Request-Class"), "must never carry auxiliary request class header")
	require.True(t, strings.HasPrefix(capturedHeader.Get("X-Claude-Code-Session-Id"), "sub2api-probe-"))
	require.Equal(t, "claude-sonnet-5-5", capturedBody["model"])
	_, hasTemp := capturedBody["temperature"]
	_, hasTopP := capturedBody["top_p"]
	_, hasTopK := capturedBody["top_k"]
	require.False(t, hasTemp, "must not send forbidden temperature")
	require.False(t, hasTopP, "must not send forbidden top_p")
	require.False(t, hasTopK, "must not send forbidden top_k")
	tools, ok := capturedBody["tools"].([]any)
	require.True(t, ok && len(tools) == 1)
	toolObj, _ := tools[0].(map[string]any)
	require.Equal(t, "Read", toolObj["name"])
}

func TestC56T04_UpstreamBillingProbe_ToolGatewayShortCircuitsUnsupported(t *testing.T) {
	var hits atomic.Int32
	cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	cfg := newC56T04Config(caFile)
	acc, _ := sealCellAccount(t, cfg, 401, cellSrv.URL, "cell-billing-1", "agw_secret_billing_005", "login", "pro", nil)
	router, _, probeSvc := setupC56T04Router(cfg, map[int64]*service.Account{401: acc}, nil)

	// 1. Enabling billing probe on ToolGateway account must be rejected.
	recEnable := httptest.NewRecorder()
	reqEnable := httptest.NewRequest(http.MethodPut, "/api/v1/admin/accounts/401/upstream-billing-probe", bytes.NewBufferString(`{"enabled":true}`))
	reqEnable.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(recEnable, reqEnable)
	require.Equal(t, http.StatusBadRequest, recEnable.Code, "body=%s", recEnable.Body.String())

	// 2. Direct manual probe must return unsupported (never missing_api_key) with zero outbound requests.
	recProbe := httptest.NewRecorder()
	reqProbe := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/401/upstream-billing-probe", nil)
	router.ServeHTTP(recProbe, reqProbe)
	require.Equal(t, http.StatusOK, recProbe.Code, "body=%s", recProbe.Body.String())
	var probeResp struct {
		Data service.UpstreamBillingProbeResult `json:"data"`
	}
	require.NoError(t, json.Unmarshal(recProbe.Body.Bytes(), &probeResp))
	require.NotNil(t, probeResp.Data.Snapshot)
	require.Equal(t, service.UpstreamBillingProbeStatusUnsupported, probeResp.Data.Snapshot.Status)
	require.Equal(t, "unsupported", probeResp.Data.Snapshot.LastError)
	require.Equal(t, int32(0), hits.Load())

	// 3. Even if legacy extra flag exists, RunDue must skip ToolGateway accounts without dialing or recording missing_api_key.
	acc.Extra[service.UpstreamBillingProbeEnabledExtraKey] = true
	require.NoError(t, probeSvc.RunDue(context.Background()))
	require.Equal(t, int32(0), hits.Load())
}

func TestC56T04_AdminToolGatewayEnforcesEZL01PublicHostsOnly(t *testing.T) {
	var hits atomic.Int32
	cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	// Deliberately disable URLAllowlist (no explicit private-node opt-in): EZL-01
	// must still attach WithHTTPUpstreamPublicHostsOnly and block 127.0.0.1 at dial time.
	cfg := newC56T04Config(caFile)
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowPrivateHosts = false
	cfg.Security.URLAllowlist.UpstreamHosts = nil

	acc, _ := sealCellAccount(t, cfg, 501, cellSrv.URL, "cell-ezl01", "agw_secret_ezl01_006", "login", "pro", nil)
	router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{501: acc}, nil)

	// 1. SyncUpstreamModelsPreview targeting loopback without explicit allowlist opt-in must be blocked before reaching Cell.
	previewBody, err := json.Marshal(map[string]any{
		"platform": "anthropic",
		"type":     "apikey",
		"credentials": map[string]any{
			"base_url": cellSrv.URL,
			"api_key":  "agw_secret_ezl01_006",
		},
		"extra": map[string]any{
			"tool_gateway_mode": true,
			"cell_id":           "cell-ezl01",
			"auth_mode":         "login",
			"subscription_type": "pro",
		},
	})
	require.NoError(t, err)
	recPrev := httptest.NewRecorder()
	reqPrev := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/sync-upstream-models-preview", bytes.NewReader(previewBody))
	reqPrev.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(recPrev, reqPrev)
	require.NotEqual(t, http.StatusOK, recPrev.Code, "preview must block private host without explicit EZL-01 opt-in: %s", recPrev.Body.String())
	require.Equal(t, int32(0), hits.Load(), "blocked preview must not dial private Cell")

	// 2. TestAccountConnection targeting loopback without explicit opt-in must emit SSE error with zero hits.
	recTest := httptest.NewRecorder()
	reqTest := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/501/test", bytes.NewBufferString(`{}`))
	reqTest.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(recTest, reqTest)
	require.Contains(t, recTest.Header().Get("Content-Type"), "text/event-stream")
	require.Contains(t, recTest.Body.String(), `"type":"error"`)
	require.Equal(t, int32(0), hits.Load(), "blocked test connection must not dial private Cell")
}

func TestC56T04_TestToolGatewayConnection_NonIdentityNormalizedModelMapping(t *testing.T) {
	const cellSecret = "agw_secret_normmap_007"
	var stage2Models []string
	var mu sync.Mutex

	cellSrv, caFile := startSelfSignedCellServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":[{"id":"claude-sonnet-5-5"}]}`))
		case "/v1/messages":
			raw, _ := io.ReadAll(r.Body)
			var payload map[string]any
			_ = json.Unmarshal(raw, &payload)
			mu.Lock()
			stage2Models = append(stage2Models, payload["model"].(string))
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_nm\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5-5\"}}\n\n" +
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n" +
				"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
		}
	}))

	cfg := newC56T04Config(caFile)
	acc, _ := sealCellAccount(t, cfg, 502, cellSrv.URL, "cell-normmap", cellSecret, "env", "", nil)
	acc.Credentials["model_mapping"] = map[string]any{
		"claude-sonnet-5-6": "claude-sonnet-5-5",
	}
	router, _, _ := setupC56T04Router(cfg, map[int64]*service.Account{502: acc}, nil)

	for _, requested := range []string{"claude-sonnet-5.6", "claude-sonnet-5-6-20261222"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/502/test", bytes.NewBufferString(`{"model_id":"`+requested+`"}`))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, "requested=%s body=%s", requested, rec.Body.String())
		require.Contains(t, rec.Body.String(), `"type":"test_complete"`, "requested=%s body=%s", requested, rec.Body.String())
		require.Contains(t, rec.Body.String(), `"success":true`, "requested=%s body=%s", requested, rec.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"claude-sonnet-5-5", "claude-sonnet-5-5"}, stage2Models)
}
