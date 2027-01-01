package admin

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/secretbox"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

type stubToolGatewayUpdateAccountRepo struct {
	service.AdminAccountRepository
	stored      *service.Account
	admittedDig string
	updateCalls int
	lastUpdated *service.Account
}

func (r *stubToolGatewayUpdateAccountRepo) GetByID(_ context.Context, id int64) (*service.Account, error) {
	if r.stored == nil || r.stored.ID != id {
		return nil, service.ErrAccountNotFound
	}
	clone := *r.stored
	clone.Credentials = maps.Clone(r.stored.Credentials)
	clone.Extra = maps.Clone(r.stored.Extra)
	return &clone, nil
}

func (r *stubToolGatewayUpdateAccountRepo) Update(_ context.Context, account *service.Account) error {
	r.updateCalls++
	clone := *account
	clone.Credentials = maps.Clone(account.Credentials)
	clone.Extra = maps.Clone(account.Extra)
	r.stored = &clone
	r.lastUpdated = &clone
	return nil
}

func (r *stubToolGatewayUpdateAccountRepo) UpdateWithAccountBillingSettings(ctx context.Context, account *service.Account, _ service.AccountBillingSettingsUpdate) error {
	return r.Update(ctx, account)
}

func (r *stubToolGatewayUpdateAccountRepo) ListByPlatform(_ context.Context, platform string) ([]service.Account, error) {
	if r.stored == nil || r.stored.Platform != platform || r.stored.Status != service.StatusActive {
		return nil, nil
	}
	clone := *r.stored
	clone.Credentials = maps.Clone(r.stored.Credentials)
	clone.Extra = maps.Clone(r.stored.Extra)
	return []service.Account{clone}, nil
}

func testCellAccountFromService(a *service.Account) *cellgateway.CellAccount {
	if a == nil {
		return nil
	}
	return &cellgateway.CellAccount{
		ID:          a.ID,
		Name:        a.Name,
		Platform:    a.Platform,
		Type:        a.Type,
		Status:      a.Status,
		Schedulable: a.Schedulable,
		Concurrency: a.Concurrency,
		Credentials: maps.Clone(a.Credentials),
		Extra:       maps.Clone(a.Extra),
	}
}

func (r *stubToolGatewayUpdateAccountRepo) ToolGatewayCellAdmissionMap(_ context.Context, accountIDs []int64) (map[int64]bool, error) {
	out := make(map[int64]bool, len(accountIDs))
	if r.stored == nil {
		return out, nil
	}
	ca := testCellAccountFromService(r.stored)
	currentDig := ca.TargetFingerprint()
	for _, id := range accountIDs {
		if id == r.stored.ID {
			out[id] = r.admittedDig != "" && currentDig == r.admittedDig
		}
	}
	return out, nil
}

func (r *stubToolGatewayUpdateAccountRepo) ActiveToolGatewayRunHoldCounts(_ context.Context, accountIDs []int64) (map[int64]int, error) {
	out := make(map[int64]int, len(accountIDs))
	for _, id := range accountIDs {
		out[id] = 0
	}
	return out, nil
}

func newTestSealedToolGatewayAccount(t *testing.T, encKey string, origin, cellID, plainKey string) (*service.Account, string, string, string) {
	t.Helper()
	box, err := secretbox.New(encKey)
	require.NoError(t, err)
	cipherText, err := box.Encrypt(plainKey)
	require.NoError(t, err)
	sum := sha256.Sum256([]byte(plainKey))
	keySHA := hex.EncodeToString(sum[:])
	digest := cellgateway.ComputeTargetDigestHex(origin, cellID, plainKey)
	now := time.Now().UTC()
	acc := &service.Account{
		ID:       701,
		Name:     "node-1/" + cellID,
		Platform: service.PlatformAnthropic,
		Type:     service.AccountTypeAPIKey,
		Status:   service.StatusActive,
		Credentials: map[string]any{
			"base_url":            origin,
			"cell_key_ciphertext": cipherText,
			"cell_key_sha256":     keySHA,
			"cell_target_digest":  digest,
		},
		Extra: map[string]any{
			"tool_gateway_mode": true,
			"node_id":           "node-1",
			"cell_id":           cellID,
			"node_schedulable":  true,
		},
		Schedulable: true,
		Concurrency: 2,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	return acc, cipherText, keySHA, digest
}

func newTestAdminUpdateRouter(cfg *config.Config, repo *stubToolGatewayUpdateAccountRepo) *gin.Engine {
	gin.SetMode(gin.TestMode)
	svc := service.NewAdminService(
		cfg,
		nil, nil, repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	h := NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	r := gin.New()
	r.PUT("/api/v1/admin/accounts/:id", h.Update)
	return r
}

func TestAccountHandlerUpdateToolGatewaySealedCellCredentials(t *testing.T) {
	const encKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const origin = "https://node.example"
	const newOrigin = "https://node-v2.example"
	const cellID = "cell-01"
	const oldKey = "sk-old-cell-secret"
	const newKey = "sk-new-cell-secret"

	t.Run("blank and whitespace api_key preserve sealed credentials and cell_admitted", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			creds map[string]any
		}{
			{
				name: "omitted api_key",
				creds: map[string]any{
					"base_url":      origin,
					"model_mapping": map[string]any{"claude-sonnet-5": "claude-sonnet-5"},
				},
			},
			{
				name: "whitespace api_key",
				creds: map[string]any{
					"base_url": origin,
					"api_key":  "   \t  ",
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := &config.Config{}
				cfg.Totp.EncryptionKey = encKey
				cfg.Totp.EncryptionKeyConfigured = true

				acc, cipherText, keySHA, digest := newTestSealedToolGatewayAccount(t, encKey, origin, cellID, oldKey)
				repo := &stubToolGatewayUpdateAccountRepo{stored: acc, admittedDig: digest}
				router := newTestAdminUpdateRouter(cfg, repo)

				body, err := json.Marshal(map[string]any{
					"notes":       "updated note",
					"concurrency": 4,
					"credentials": tc.creds,
				})
				require.NoError(t, err)

				req := httptest.NewRequest(http.MethodPut, "/api/v1/admin/accounts/701", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)

				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				rawBody := rec.Body.String()
				require.NotContains(t, rawBody, "cell_key_ciphertext")
				require.NotContains(t, rawBody, cipherText)
				require.NotContains(t, rawBody, oldKey)

				var resp struct {
					Data map[string]any `json:"data"`
				}
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
				cs, ok := resp.Data["credentials_status"].(map[string]any)
				require.True(t, ok, "PUT response must include credentials_status")
				require.Equal(t, true, cs["has_api_key"])

				// Repository stored credentials must remain sealed with zero api_key key.
				require.Equal(t, 1, repo.updateCalls)
				_, hasPlainKey := repo.lastUpdated.Credentials["api_key"]
				require.False(t, hasPlainKey, "blank/whitespace api_key must not write api_key key into credentials")
				require.Equal(t, cipherText, repo.lastUpdated.Credentials["cell_key_ciphertext"])
				require.Equal(t, keySHA, repo.lastUpdated.Credentials["cell_key_sha256"])
				require.Equal(t, digest, repo.lastUpdated.Credentials["cell_target_digest"])

				// ResolveCellAPIKey must still decrypt and match TargetDigest.
				resolved, err := testCellAccountFromService(repo.lastUpdated).ResolveCellAPIKey(cfg)
				require.NoError(t, err)
				require.Equal(t, oldKey, resolved)

				// Admission remains valid because target digest did not change.
				admMap, err := repo.ToolGatewayCellAdmissionMap(context.Background(), []int64{701})
				require.NoError(t, err)
				require.True(t, admMap[701])
			})
		}
	})

	t.Run("base_url edit with blank api_key recomputes cell_target_digest and keeps key resolvable", func(t *testing.T) {
		cfg := &config.Config{}
		cfg.Totp.EncryptionKey = encKey
		cfg.Totp.EncryptionKeyConfigured = true

		acc, cipherText, _, oldDigest := newTestSealedToolGatewayAccount(t, encKey, origin, cellID, oldKey)
		repo := &stubToolGatewayUpdateAccountRepo{stored: acc, admittedDig: oldDigest}
		router := newTestAdminUpdateRouter(cfg, repo)

		body, err := json.Marshal(map[string]any{
			"credentials": map[string]any{
				"base_url": newOrigin,
			},
		})
		require.NoError(t, err)

		req := httptest.NewRequest(http.MethodPut, "/api/v1/admin/accounts/701", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), "cell_key_ciphertext")
		require.NotContains(t, rec.Body.String(), cipherText)

		wantDigest := cellgateway.ComputeTargetDigestHex(newOrigin, cellID, oldKey)
		require.Equal(t, newOrigin, repo.lastUpdated.Credentials["base_url"])
		require.Equal(t, wantDigest, repo.lastUpdated.Credentials["cell_target_digest"])
		_, hasPlainKey := repo.lastUpdated.Credentials["api_key"]
		require.False(t, hasPlainKey)

		resolved, err := testCellAccountFromService(repo.lastUpdated).ResolveCellAPIKey(cfg)
		require.NoError(t, err)
		require.Equal(t, oldKey, resolved)

		admMap, err := repo.ToolGatewayCellAdmissionMap(context.Background(), []int64{701})
		require.NoError(t, err)
		require.False(t, admMap[701], "destination change must invalidate prior cell_admitted")
	})

	t.Run("explicit new api_key re-seals credentials cleanly without stale digest mismatch", func(t *testing.T) {
		cfg := &config.Config{}
		cfg.Totp.EncryptionKey = encKey
		cfg.Totp.EncryptionKeyConfigured = true

		acc, oldCipher, _, oldDigest := newTestSealedToolGatewayAccount(t, encKey, origin, cellID, oldKey)
		repo := &stubToolGatewayUpdateAccountRepo{stored: acc, admittedDig: oldDigest}
		router := newTestAdminUpdateRouter(cfg, repo)

		body, err := json.Marshal(map[string]any{
			"credentials": map[string]any{
				"base_url": origin,
				"api_key":  newKey,
			},
		})
		require.NoError(t, err)

		req := httptest.NewRequest(http.MethodPut, "/api/v1/admin/accounts/701", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		rawBody := rec.Body.String()
		require.NotContains(t, rawBody, "cell_key_ciphertext")
		require.NotContains(t, rawBody, oldCipher)
		require.NotContains(t, rawBody, newKey)
		require.NotContains(t, rawBody, oldKey)

		var resp struct {
			Data map[string]any `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		cs, ok := resp.Data["credentials_status"].(map[string]any)
		require.True(t, ok)
		require.Equal(t, true, cs["has_api_key"])

		_, hasPlainKey := repo.lastUpdated.Credentials["api_key"]
		require.False(t, hasPlainKey, "re-sealed update must not store plaintext api_key")
		require.NotEqual(t, oldCipher, repo.lastUpdated.Credentials["cell_key_ciphertext"])
		require.Equal(t, cellgateway.ComputeTargetDigestHex(origin, cellID, newKey), repo.lastUpdated.Credentials["cell_target_digest"])

		resolved, err := testCellAccountFromService(repo.lastUpdated).ResolveCellAPIKey(cfg)
		require.NoError(t, err)
		require.Equal(t, newKey, resolved)

		admMap, err := repo.ToolGatewayCellAdmissionMap(context.Background(), []int64{701})
		require.NoError(t, err)
		require.False(t, admMap[701], "key rotation must invalidate prior cell_admitted")
	})

	t.Run("explicit new api_key without encryption key stores plaintext and removes stale sealed keys", func(t *testing.T) {
		cfg := &config.Config{} // no EncryptionKeyConfigured
		acc, oldCipher, _, oldDigest := newTestSealedToolGatewayAccount(t, encKey, origin, cellID, oldKey)
		repo := &stubToolGatewayUpdateAccountRepo{stored: acc, admittedDig: oldDigest}
		router := newTestAdminUpdateRouter(cfg, repo)

		body, err := json.Marshal(map[string]any{
			"credentials": map[string]any{
				"base_url": origin,
				"api_key":  newKey,
			},
		})
		require.NoError(t, err)

		req := httptest.NewRequest(http.MethodPut, "/api/v1/admin/accounts/701", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), newKey)
		require.NotContains(t, rec.Body.String(), oldCipher)
		require.NotContains(t, rec.Body.String(), "cell_key_ciphertext")

		require.Equal(t, newKey, repo.lastUpdated.Credentials["api_key"])
		require.NotContains(t, repo.lastUpdated.Credentials, "cell_key_ciphertext")
		require.NotContains(t, repo.lastUpdated.Credentials, "cell_key_sha256")
		require.NotContains(t, repo.lastUpdated.Credentials, "cell_target_digest")

		resolved, err := testCellAccountFromService(repo.lastUpdated).ResolveCellAPIKey(cfg)
		require.NoError(t, err)
		require.Equal(t, newKey, resolved)
	})
}
