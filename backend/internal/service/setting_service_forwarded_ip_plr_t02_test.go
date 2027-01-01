//go:build unit

package service

import (
	"context"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type initDefaultsRepoStub struct {
	saved map[string]string
}

func (s *initDefaultsRepoStub) Get(context.Context, string) (*Setting, error) {
	return nil, ErrSettingNotFound
}
func (s *initDefaultsRepoStub) GetValue(context.Context, string) (string, error) {
	return "", ErrSettingNotFound
}
func (s *initDefaultsRepoStub) Set(context.Context, string, string) error { return nil }
func (s *initDefaultsRepoStub) GetMultiple(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}
func (s *initDefaultsRepoStub) SetMultiple(_ context.Context, settings map[string]string) error {
	s.saved = make(map[string]string, len(settings))
	for k, v := range settings {
		s.saved[k] = v
	}
	return nil
}
func (s *initDefaultsRepoStub) GetAll(context.Context) (map[string]string, error) {
	return map[string]string{}, nil
}
func (s *initDefaultsRepoStub) Delete(context.Context, string) error { return nil }

func TestPLRT02_InitializeDefaultSettingsPersistsTrustForwardedIPFalse(t *testing.T) {
	repo := &initDefaultsRepoStub{}
	cfg := &config.Config{}
	svc := NewSettingService(repo, cfg)

	require.NoError(t, svc.InitializeDefaultSettings(context.Background()))
	require.Equal(t, "false", repo.saved[SettingKeyAPIKeyACLTrustForwardedIP],
		"fresh installation default must persist api_key_acl_trust_forwarded_ip=false")
}

func TestPLRT02_LoadForwardedClientIPSettingsNeverAutoFlipsFalseToTrue(t *testing.T) {
	cases := []struct {
		name              string
		values            map[string]string
		trustedProxiesSet bool
	}{
		{
			name:              "legacy false without v2 marker and without trusted_proxies stays false",
			values:            map[string]string{SettingKeyAPIKeyACLTrustForwardedIP: "false"},
			trustedProxiesSet: false,
		},
		{
			name:              "legacy false without v2 marker and with trusted_proxies stays false",
			values:            map[string]string{SettingKeyAPIKeyACLTrustForwardedIP: "false"},
			trustedProxiesSet: true,
		},
		{
			name:              "missing stored value defaults to false",
			values:            map[string]string{},
			trustedProxiesSet: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &forwardedIPMigrationRepoStub{values: tc.values}
			cfg := &config.Config{
				Server: config.ServerConfig{TrustedProxiesConfigured: tc.trustedProxiesSet},
			}
			svc := NewSettingService(repo, cfg)

			require.NoError(t, svc.LoadForwardedClientIPSettings(context.Background()))
			require.False(t, cfg.TrustForwardedIPForAPIKeyACL(),
				"LoadForwardedClientIPSettings must never auto-flip trust_forwarded_ip_for_api_key_acl to true")
			require.NotEqual(t, "true", repo.updates[SettingKeyAPIKeyACLTrustForwardedIP],
				"LoadForwardedClientIPSettings must never write api_key_acl_trust_forwarded_ip=true during migration")
		})
	}
}
