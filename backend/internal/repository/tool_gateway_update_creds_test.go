package repository

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPreserveToolGatewayLockedCredentials(t *testing.T) {
	current := map[string]any{
		"base_url":            "https://node.example",
		"control_base_url":    "https://node-admin.example",
		"node_control_token":  "ctrl-secret",
		"cell_key_ciphertext": "enc:v1:old",
		"cell_key_sha256":     "old-sha",
		"cell_target_digest":  "old-digest",
	}

	t.Run("partial update without key preserves sealed tuple and control creds", func(t *testing.T) {
		incoming := map[string]any{
			"base_url":      "https://node.example",
			"model_mapping": map[string]any{"a": "b"},
		}
		got := preserveToolGatewayLockedCredentials(current, incoming, true)
		require.Equal(t, "enc:v1:old", got["cell_key_ciphertext"])
		require.Equal(t, "old-sha", got["cell_key_sha256"])
		require.Equal(t, "old-digest", got["cell_target_digest"])
		require.Equal(t, "https://node.example", got["base_url"])
		require.Equal(t, "https://node-admin.example", got["control_base_url"])
		require.Equal(t, "ctrl-secret", got["node_control_token"])
		_, hasAPIKey := got["api_key"]
		require.False(t, hasAPIKey)
	})

	t.Run("re-sealed update keeps new sealed tuple and base_url while preserving control creds", func(t *testing.T) {
		incoming := map[string]any{
			"base_url":            "https://node-v2.example",
			"cell_key_ciphertext": "enc:v1:new",
			"cell_key_sha256":     "new-sha",
			"cell_target_digest":  "new-digest",
			"node_control_token":  "attacker-override",
		}
		got := preserveToolGatewayLockedCredentials(current, incoming, true)
		require.Equal(t, "https://node-v2.example", got["base_url"])
		require.Equal(t, "enc:v1:new", got["cell_key_ciphertext"])
		require.Equal(t, "new-sha", got["cell_key_sha256"])
		require.Equal(t, "new-digest", got["cell_target_digest"])
		require.Equal(t, "https://node-admin.example", got["control_base_url"])
		require.Equal(t, "ctrl-secret", got["node_control_token"])
	})

	t.Run("explicit plaintext api_key update keeps new key without restoring stale sealed tuple", func(t *testing.T) {
		incoming := map[string]any{
			"base_url": "https://node.example",
			"api_key":  "sk-new-plain",
		}
		got := preserveToolGatewayLockedCredentials(current, incoming, true)
		require.Equal(t, "sk-new-plain", got["api_key"])
		require.NotContains(t, got, "cell_key_ciphertext")
		require.NotContains(t, got, "cell_key_sha256")
		require.NotContains(t, got, "cell_target_digest")
		require.Equal(t, "https://node-admin.example", got["control_base_url"])
		require.Equal(t, "ctrl-secret", got["node_control_token"])
	})
}
