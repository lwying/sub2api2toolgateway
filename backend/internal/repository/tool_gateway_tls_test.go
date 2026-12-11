package repository

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

func TestToolGatewayRefusesUnlistedPrivateNode(t *testing.T) {
	// An administrator's general allow-private switch is not an explicit Node Ingress allowlist entry.
	node := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unapproved node received credentials") }))
	defer node.Close()
	cfg := &config.Config{}
	cfg.Security.URLAllowlist.AllowPrivateHosts = true
	cfg.Gateway.ToolGatewayCAFile = filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(cfg.Gateway.ToolGatewayCAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: node.Certificate().Raw}), 0600))
	gw := service.NewGatewayService(nil, nil, nil, nil, nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, nil, NewHTTPUpstream(cfg), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	a := &service.Account{Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey, Credentials: map[string]any{"base_url": node.URL, "api_key": "dummy"}, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "one"}}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/v1/messages/count_tokens", nil)
	require.Error(t, gw.ForwardCountTokens(context.Background(), c, a, &service.ParsedRequest{Body: service.NewRequestBodyRef([]byte(`{}`))}))
	require.Equal(t, http.StatusBadGateway, w.Code)
}

func TestToolGatewayControlledCA(t *testing.T) {
	node := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != "test-cell" {
			t.Error("wrong Cell credential at TLS receiver")
		}
		_, _ = w.Write([]byte(`{"input_tokens":3}`))
	}))
	defer node.Close()
	ca := filepath.Join(t.TempDir(), "root.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: node.Certificate().Raw}), 0600))
	cfg := &config.Config{}
	v := viper.New()
	v.Set("gateway.tool_gateway_ca_file", ca)
	require.NoError(t, v.Unmarshal(cfg))
	cfg.Security.URLAllowlist.Enabled = true
	cfg.Security.URLAllowlist.AllowPrivateHosts = true
	cfg.Security.URLAllowlist.UpstreamHosts = []string{"127.0.0.1"}
	upstream := NewHTTPUpstream(cfg)
	gw := service.NewGatewayService(nil, nil, nil, nil, nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, nil, upstream, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	a := &service.Account{ID: 4, Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "one"}, Credentials: map[string]any{"base_url": node.URL, "api_key": "test-cell"}}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/v1/messages/count_tokens", nil)
	p := &service.ParsedRequest{Body: service.NewRequestBodyRef([]byte(`{"model":"test"}`))}
	err := gw.ForwardCountTokens(context.Background(), c, a, p)
	require.NoError(t, err)
	require.Equal(t, `{"input_tokens":3}`, w.Body.String())
	// The production dispatch path must open sealed rows only for the bound origin.
	cfg.Totp.EncryptionKeyConfigured = true
	cfg.Totp.EncryptionKey = "3434343434343434343434343434343434343434343434343434343434343434"
	enc, err := NewAESEncryptor(cfg)
	require.NoError(t, err)
	sealed, err := enc.Encrypt("test-cell")
	require.NoError(t, err)
	a.Credentials = map[string]any{"base_url": node.URL, "cell_key_ciphertext": sealed, "cell_target_digest": service.CellTargetDigest(node.URL, "one", "test-cell")}
	w = httptest.NewRecorder()
	c, _ = gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/v1/messages/count_tokens", nil)
	require.NoError(t, gw.ForwardCountTokens(context.Background(), c, a, p))
	require.Equal(t, `{"input_tokens":3}`, w.Body.String())
	a.Extra["cell_id"] = "other"
	require.Error(t, gw.ForwardCountTokens(context.Background(), c, a, p))
	// Same host, same account ID, ordinary channel: the Cell CA must not leak from the cached transport.
	req, _ := http.NewRequest("GET", node.URL, nil)
	resp, err := upstream.Do(req, "", a.ID, 1)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err)
}
