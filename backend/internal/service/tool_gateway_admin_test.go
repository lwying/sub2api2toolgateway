//go:build unit

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestToolGatewayAdminRequiresCellIdentityAndHTTPSOrigin(t *testing.T) {
	for _, tc := range []struct{ base, id, key string }{{"http://node.example", "one", "dummy"}, {"https://node.example", "", "dummy"}, {"https://node.example", "one", ""}, {"https://node.example/other", "one", "dummy"}} {
		repo := &longContextBillingRepoStub{}
		admin := &adminServiceImpl{accountRepo: repo}
		extra := map[string]any{"cell_id": tc.id, "tool_gateway_mode": true}
		creds := map[string]any{"base_url": tc.base, "api_key": tc.key}
		_, err := admin.CreateAccount(context.Background(), &CreateAccountInput{Name: "cell", Platform: PlatformAnthropic, Type: AccountTypeAPIKey, Extra: extra, Credentials: creds, SkipDefaultGroupBind: true})
		require.Error(t, err)
		require.Nil(t, repo.createdAccount)
		repo.account = &Account{ID: 1, Type: AccountTypeAPIKey, Platform: PlatformAnthropic, Credentials: creds}
		_, err = admin.UpdateAccount(context.Background(), 1, &UpdateAccountInput{Extra: extra})
		require.Error(t, err)
	}
}
