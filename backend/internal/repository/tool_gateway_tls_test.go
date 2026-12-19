package repository

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

type tlsTestAccountRepo struct {
	service.AccountRepository
	account *service.Account
}

func (r *tlsTestAccountRepo) GetByID(context.Context, int64) (*service.Account, error) {
	return r.account, nil
}

func (r *tlsTestAccountRepo) GetByIDs(context.Context, []int64) ([]*service.Account, error) {
	return []*service.Account{r.account}, nil
}

func (r *tlsTestAccountRepo) ListSchedulable(context.Context) ([]service.Account, error) {
	return []service.Account{*r.account}, nil
}

func (r *tlsTestAccountRepo) ListSchedulableByGroupID(context.Context, int64) ([]service.Account, error) {
	return []service.Account{*r.account}, nil
}

func (r *tlsTestAccountRepo) ListSchedulableByPlatform(context.Context, string) ([]service.Account, error) {
	return []service.Account{*r.account}, nil
}

func (r *tlsTestAccountRepo) ListSchedulableByPlatforms(context.Context, []string) ([]service.Account, error) {
	return []service.Account{*r.account}, nil
}

func (r *tlsTestAccountRepo) ListSchedulableByGroupIDAndPlatform(context.Context, int64, string) ([]service.Account, error) {
	return []service.Account{*r.account}, nil
}

func (r *tlsTestAccountRepo) ListSchedulableByGroupIDAndPlatforms(context.Context, int64, []string) ([]service.Account, error) {
	return []service.Account{*r.account}, nil
}

func runTLSTestCountTokens(t *testing.T, cfg *config.Config, upstream service.HTTPUpstream, a *service.Account, body []byte) (*httptest.ResponseRecorder, error) {
	t.Helper()
	const gid int64 = 701
	if a.ID <= 0 {
		a.ID = 4
	}
	a.Status = service.StatusActive
	a.Schedulable = true
	a.GroupIDs = []int64{gid}
	a.AccountGroups = []service.AccountGroup{{AccountID: a.ID, GroupID: gid}}

	ledger := cellgateway.NewMemCellLedgerAdapter()
	ledger.PutGroup(cellgateway.MemGroup{ID: gid, Name: "tls-test", Platform: service.PlatformAnthropic})
	ca := cellgateway.CellAccount{
		ID:          a.ID,
		Name:        "tls-cell",
		Platform:    a.Platform,
		Type:        a.Type,
		Status:      a.Status,
		Schedulable: a.Schedulable,
		Concurrency: 2,
		GroupIDs:    []int64{gid},
		Credentials: a.Credentials,
		Extra:       a.Extra,
	}
	ledger.PutAccount(ca)
	ledger.BindAccountGroups(ca.ID, []int64{gid})
	_, err := ledger.AdmitCell(context.Background(), ca.ID)
	require.NoError(t, err)

	gw := service.NewGatewayService(&tlsTestAccountRepo{account: a}, nil, nil, nil, nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, nil, upstream, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	gw.SetCellLedger(ledger)

	grp := &service.Group{ID: gid, Name: "tls-test", Platform: service.PlatformAnthropic, Status: service.StatusActive, Hydrated: true}
	gidVal := gid
	key := &service.APIKey{ID: 1, UserID: 1, GroupID: &gidVal, Group: grp}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", nil)
	c.Request.Header.Set("X-Claude-Code-Session-Id", "tls-test-session")
	ctx := context.WithValue(context.Background(), ctxkey.Group, grp)
	c.Request = c.Request.WithContext(ctx)

	handled, _, segErr := gw.CellGateway().HandleSegment(ctx, cellgateway.SegmentRequest{
		GroupID:   &gidVal,
		UserID:    1,
		Path:      "/v1/messages/count_tokens",
		Header:    c.Request.Header,
		Body:      body,
		Model:     "claude-sonnet-5-5",
		CountOnly: true,
		Response:  w,
		Hooks:     gw.BuildCellSegmentHooks(c, key, service.CellSegmentCallbacks{}, nil),
	})
	require.True(t, handled)
	return w, segErr
}

func TestToolGatewayRefusesUnlistedPrivateNode(t *testing.T) {
	// An administrator's general allow-private switch is not an explicit Node Ingress allowlist entry.
	node := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unapproved node received credentials") }))
	defer node.Close()
	cfg := &config.Config{}
	cfg.Security.URLAllowlist.AllowPrivateHosts = true
	cfg.Gateway.ToolGatewayCAFile = filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(cfg.Gateway.ToolGatewayCAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: node.Certificate().Raw}), 0600))
	a := &service.Account{Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey, Credentials: map[string]any{"base_url": node.URL, "api_key": "dummy"}, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "one"}}
	w, err := runTLSTestCountTokens(t, cfg, NewHTTPUpstream(cfg), a, []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`))
	require.Error(t, err)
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
	a := &service.Account{ID: 4, Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "one"}, Credentials: map[string]any{"base_url": node.URL, "api_key": "test-cell"}}
	body := []byte(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`)
	w, err := runTLSTestCountTokens(t, cfg, upstream, a, body)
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
	w, err = runTLSTestCountTokens(t, cfg, upstream, a, body)
	require.NoError(t, err)
	require.Equal(t, `{"input_tokens":3}`, w.Body.String())
	a.Extra["cell_id"] = "other"
	w, err = runTLSTestCountTokens(t, cfg, upstream, a, body)
	require.Error(t, err)
	require.Equal(t, http.StatusBadGateway, w.Code)
	// Same host, same account ID, ordinary channel: the Cell CA must not leak from the cached transport.
	req, _ := http.NewRequest("GET", node.URL, nil)
	resp, err := upstream.Do(req, "", a.ID, 1)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err)
}
