//go:build unit

package service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCellSafeCodeAcceptsBoundedDisplayText(t *testing.T) {
	max := strings.Repeat("字", 128)
	for _, value := range []string{"Claude Max", "90% / week (UTC): reset", max} {
		require.Equal(t, value, CellSafeCode("  "+value+"  "))
	}
	for _, value := range []string{" ", "line\nline", "line\rline", "line\u2028line", "line\u2029line", "a\x00b", "<tag>", max + "字", "a\xffb"} {
		require.Empty(t, CellSafeCode(value), "%q", value)
	}
}

func TestCellProjectionPreservesSubscriptionReasonAndCreditLabel(t *testing.T) {
	cell := ToolGatewaySyncCellInput{
		SubscriptionType: new(" Claude Max "),
		NodeReason:       new("Ready (manual login)"),
		ResetCredits: map[string]any{"credits": []any{
			map[string]any{"label": " Weekly reset (UTC) ", "state": "held", "api_key": "fixture-key", "node_control_token": "fixture-token"},
			map[string]any{"label": "<tag>"},
		}},
	}
	patch := cell.Projection()
	require.Equal(t, "Claude Max", patch["subscription_type"])
	require.Equal(t, "Ready (manual login)", patch["node_reason"])
	require.Equal(t, map[string]any{"credits": []any{
		map[string]any{"label": "Weekly reset (UTC)", "state": "held"},
		map[string]any{"label": ""},
	}}, patch["reset_credits"])
}
