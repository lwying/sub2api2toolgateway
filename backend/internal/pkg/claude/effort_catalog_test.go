package claude

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEffortLevelsForModel(t *testing.T) {
	t.Parallel()

	tests := []struct {
		model string
		want  []string
	}{
		{model: "claude-opus-4-6", want: []string{"low", "medium", "high", "max"}},
		{model: "anthropic/claude-sonnet-4-6", want: []string{"low", "medium", "high", "max"}},
		{model: "claude-opus-5", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "claude-opus-4.8", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "claude-fable-5.2", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "claude-fable-5.1", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "claude-opus-5-6", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "anthropic/claude-opus-5.6", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "global.anthropic.claude-opus-5-6", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "claude-sonnet-5-6", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "global.anthropic.claude-sonnet-5-6", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "anthropic/claude-opus-5.5", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "claude-sonnet-5-5", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "claude-haiku-5-5", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "anthropic/claude-haiku-5.5", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "us.anthropic.claude-haiku-5-5", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "us.anthropic.claude-sonnet-5-5", want: []string{"low", "medium", "high", "xhigh", "max"}},
		{model: "claude-opus-4-5-20251101", want: []string{"low", "medium", "high"}},
		{model: "claude-haiku-4-5-20251001", want: nil},
		{model: "gpt-5.6", want: nil},
	}
	for _, tt := range tests {
		t.Run(tt.model, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, EffortLevelsForModel(tt.model))
		})
	}
}

func TestIsOpus55OpenRouterExactAlias(t *testing.T) {
	t.Parallel()
	for _, model := range []string{"claude-opus-5-5", "anthropic/claude-opus-5.5"} {
		require.True(t, IsOpus55(model), model)
	}
	for _, model := range []string{"claude-opus-5", "anthropic/claude-opus-5.6", "anthropic/claude-opus-5.5-preview"} {
		require.False(t, IsOpus55(model), model)
	}
}

func TestIsSonnet55(t *testing.T) {
	t.Parallel()
	for _, model := range []string{
		"claude-sonnet-5-5",
		"anthropic/claude-sonnet-5.5",
		"anthropic.claude-sonnet-5-5",
		"us.anthropic.claude-sonnet-5-5",
		"us-gov.anthropic.claude-sonnet-5-5",
		"global.anthropic.claude-sonnet-5-5-thinking",
	} {
		require.True(t, IsSonnet55(model), model)
	}
	for _, model := range []string{"claude-sonnet-5", "claude-sonnet-5-5-preview", "claude-opus-5-5"} {
		require.False(t, IsSonnet55(model), model)
	}
}

func TestIsHaiku55(t *testing.T) {
	t.Parallel()
	for _, model := range []string{
		"claude-haiku-5-5",
		"anthropic/claude-haiku-5.5",
		"anthropic.claude-haiku-5-5",
		"us.anthropic.claude-haiku-5-5",
		"global.anthropic.claude-haiku-5-5-thinking",
	} {
		require.True(t, IsHaiku55(model), model)
	}
	for _, model := range []string{"claude-haiku-5", "claude-haiku-4-5", "claude-haiku-4-5-20251001", "claude-sonnet-5-5", "claude-opus-5-5"} {
		require.False(t, IsHaiku55(model), model)
	}
}

func TestClaudeLongContextSelectorNormalization(t *testing.T) {
	t.Parallel()

	for _, model := range []string{
		"claude-opus-5-5[1m]",
		"claude-opus-5-5[1M]",
		"claude-opus-5-5[1m][1m]",
		"anthropic/claude-opus-5.5[1m]",
		"us.anthropic.claude-opus-5-5-20260922[1m]",
	} {
		require.True(t, IsOpus55(model), model)
		require.Equal(t, []string{"low", "medium", "high", "xhigh", "max"}, EffortLevelsForModel(model), model)
	}
	for _, model := range []string{
		"claude-sonnet-5-5[1m]",
		"claude-sonnet-5-5[1M][1m]",
		"anthropic/claude-sonnet-5.5[1M]",
		"anthropic/claude-sonnet-5.5-20260928[1m]",
		"openrouter/anthropic/claude-sonnet-5.5[1m]",
	} {
		require.True(t, IsSonnet55(model), model)
	}
	for _, model := range []string{
		"claude-haiku-5-5[1m]",
		"claude-haiku-5-5[1M][1m]",
	} {
		require.True(t, IsHaiku55(model), model)
	}
	for _, model := range []string{
		"claude-fable-5-2[1m]",
		"claude-fable-5-2[1M][1m]",
	} {
		require.True(t, IsFable52(model), model)
	}
	for _, model := range []string{
		"claude-mythos-5-2[1m]",
		"claude-mythos-5-2[1M][1m]",
		"claude-mythos-5.2[1m]",
	} {
		require.True(t, IsMythos52(model), model)
	}
}

func TestIsSonnet5(t *testing.T) {
	t.Parallel()

	for _, model := range []string{
		"claude-sonnet-5",
		"CLAUDE-SONNET-5",
		"claude-sonnet-5[1m]",
		"claude-sonnet-5[1M]",
		"claude-sonnet-5[1m][1m]",
		"claude-sonnet-5-20260701",
		"claude-sonnet-5-20260701[1m]",
		"claude-sonnet-5@20260701",
		"claude-sonnet-5@20260701[1m]",
		"claude-sonnet-5-thinking",
		"claude-sonnet-5-thinking[1m]",
		"models/claude-sonnet-5[1m]",
		"anthropic/claude-sonnet-5",
		"anthropic/claude-sonnet-5[1m]",
		"openrouter/anthropic/claude-sonnet-5[1m]",
		"publishers/anthropic/models/claude-sonnet-5[1m]",
		"anthropic.claude-sonnet-5",
		"us.anthropic.claude-sonnet-5-v1",
		"us.anthropic.claude-sonnet-5-v1:0",
		"us.anthropic.claude-sonnet-5-v1[1m]",
		"global.anthropic.claude-sonnet-5-thinking[1M][1m]",
	} {
		require.True(t, IsSonnet5(model), model)
		require.Equal(t, []string{"low", "medium", "high", "xhigh", "max"}, EffortLevelsForModel(model), model)
	}

	// Strictly exclude 5-5, 5.5, 50, preview, forged prefixes, and other families.
	for _, model := range []string{
		"claude-sonnet-5-5",
		"claude-sonnet-5-5[1m]",
		"anthropic/claude-sonnet-5.5",
		"anthropic/claude-sonnet-5.5[1m]",
		"claude-sonnet-50",
		"claude-sonnet-50[1m]",
		"claude-sonnet-5-preview",
		"claude-sonnet-4-6",
		"claude-sonnet-4-5",
		"claude-opus-5",
		"evil-claude-sonnet-5[1m]",
		"kimi-k3[1m]",
	} {
		require.False(t, IsSonnet5(model), model)
	}
}

func TestStripLongContextSuffix(t *testing.T) {
	t.Parallel()

	// Claude/Anthropic namespace models strip trailing [1m]/[1M] (including repeats).
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"claude-sonnet-5[1m]", "claude-sonnet-5"},
		{"claude-sonnet-5[1M]", "claude-sonnet-5"},
		{"claude-sonnet-5[1m][1m]", "claude-sonnet-5"},
		{"claude-sonnet-5[1M][1m]", "claude-sonnet-5"},
		{"anthropic/claude-opus-5-5[1m]", "anthropic/claude-opus-5-5"},
		{"openrouter/anthropic/claude-sonnet-5[1m]", "openrouter/anthropic/claude-sonnet-5"},
		{"publishers/anthropic/models/claude-sonnet-5[1m]", "publishers/anthropic/models/claude-sonnet-5"},
		{"us.anthropic.claude-haiku-5-5[1m]", "us.anthropic.claude-haiku-5-5"},
		{"models/claude-fable-5-2[1M]", "models/claude-fable-5-2"},
		// Suffix in middle is not stripped.
		{"claude-opus-4-8[1m]-preview", "claude-opus-4-8[1m]-preview"},
		// Non-Claude models & forged prefixes MUST NEVER strip [1m].
		{"kimi-k3[1m]", "kimi-k3[1m]"},
		{"kimi-k3[1M]", "kimi-k3[1M]"},
		{"moonshot/kimi-k3[1m]", "moonshot/kimi-k3[1m]"},
		{"evil-claude-sonnet-5[1m]", "evil-claude-sonnet-5[1m]"},
		{"claude/kimi-k3[1m]", "claude/kimi-k3[1m]"},
		{"anthropic/kimi-k3[1m]", "anthropic/kimi-k3[1m]"},
		{"openrouter/anthropic/kimi-k3[1m]", "openrouter/anthropic/kimi-k3[1m]"},
		{"anthropic.kimi-k3[1m]", "anthropic.kimi-k3[1m]"},
		{"claude-forged/kimi-k3[1m]", "claude-forged/kimi-k3[1m]"},
		{"anthropic/gpt-5.4[1m]", "anthropic/gpt-5.4[1m]"},
		{"claude-forged/gpt-5.4[1m]", "claude-forged/gpt-5.4[1m]"},
		{"foo/claude-forged/gpt-5.4[1m]", "foo/claude-forged/gpt-5.4[1m]"},
		{"evil.anthropic.claude-sonnet-5[1m]", "evil.anthropic.claude-sonnet-5[1m]"},
		{"deepseek-flash[1m]", "deepseek-flash[1m]"},
		{"gpt-5.4[1m]", "gpt-5.4[1m]"},
		{"[1m]", "[1m]"},
	} {
		require.Equal(t, tc.want, StripLongContextSuffix(tc.in), tc.in)
	}

	for _, forged := range []string{
		"evil-claude-sonnet-5[1m]",
		"claude/kimi-k3[1m]",
		"anthropic/kimi-k3[1m]",
		"openrouter/anthropic/kimi-k3[1m]",
		"anthropic.kimi-k3[1m]",
		"claude-forged/kimi-k3[1m]",
		"anthropic/gpt-5.4[1m]",
		"claude-forged/gpt-5.4[1m]",
		"foo/claude-forged/gpt-5.4[1m]",
		"evil.anthropic.claude-sonnet-5[1m]",
	} {
		require.False(t, IsNamespaceModel(forged), "IsNamespaceModel(%s) must be false", forged)
	}
}

func TestClaude56ModelID(t *testing.T) {
	t.Parallel()
	for model, id := range map[string]string{
		"claude-opus-5-6":                    "claude-opus-5-6",
		"anthropic/claude-sonnet-5.6":        "claude-sonnet-5-6",
		"models/claude-opus-5-6-thinking":    "claude-opus-5-6",
		"claude-sonnet-5-6-20261221":         "claude-sonnet-5-6",
		"claude-opus-5-6@20261221":           "claude-opus-5-6",
		"global.anthropic.claude-opus-5-6":   "claude-opus-5-6",
		"global.anthropic.claude-sonnet-5-6": "claude-sonnet-5-6",
		"us.anthropic.claude-opus-5-6":       "claude-opus-5-6",
		"us-gov.anthropic.claude-sonnet-5-6": "claude-sonnet-5-6",
		"claude-opus-5-5":                    "",
		"claude-sonnet-5-6-preview":          "",
		"claude-opus-5-6@latest":             "",
		"claude-opus-5-60":                   "",
	} {
		require.Equal(t, id, Claude56ModelID(model), model)
	}
}
