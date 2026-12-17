//go:build unit

package service

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNormalizeAllowedClientOS(t *testing.T) {
	t.Run("empty and nil return empty non-nil slice", func(t *testing.T) {
		gotNil, err := NormalizeAllowedClientOS(nil)
		require.NoError(t, err)
		require.NotNil(t, gotNil)
		require.Empty(t, gotNil)

		gotEmpty, err := NormalizeAllowedClientOS([]string{})
		require.NoError(t, err)
		require.NotNil(t, gotEmpty)
		require.Empty(t, gotEmpty)
	})

	t.Run("normalizes case, trims whitespace, dedupes, and sorts", func(t *testing.T) {
		got, err := NormalizeAllowedClientOS([]string{" Windows ", "windows", "MacOS", "LINUX", "macos"})
		require.NoError(t, err)
		require.Equal(t, []string{"linux", "macos", "windows"}, got)

		gotSingle, err := NormalizeAllowedClientOS([]string{"Windows", "windows"})
		require.NoError(t, err)
		require.Equal(t, []string{"windows"}, gotSingle)
	})

	t.Run("rejects invalid or unknown OS values", func(t *testing.T) {
		for _, bad := range [][]string{
			{"android"},
			{"ios"},
			{"freebsd"},
			{"win32"},
			{"darwin"},
			{""},
			{"   "},
			{"windows", "unknown"},
		} {
			got, err := NormalizeAllowedClientOS(bad)
			require.Error(t, err, "expected error for %v", bad)
			require.Nil(t, got)
		}
	})
}

func TestDetectClientOS_PrecedenceAndFailClosed(t *testing.T) {
	t.Run("primary X-Stainless-OS normalization", func(t *testing.T) {
		cases := []struct {
			header string
			want   string
		}{
			{"Windows", ClientOSWindows},
			{"windows", ClientOSWindows},
			{"win32", ClientOSWindows},
			{"Win", ClientOSWindows},
			{"MacOS", ClientOSMacOS},
			{"macos", ClientOSMacOS},
			{"Darwin", ClientOSMacOS},
			{"mac", ClientOSMacOS},
			{"OSX", ClientOSMacOS},
			{"OS X", ClientOSMacOS},
			{"Linux", ClientOSLinux},
			{"linux", ClientOSLinux},
		}
		for _, tc := range cases {
			h := http.Header{}
			h.Set("X-Stainless-OS", tc.header)
			require.Equal(t, tc.want, DetectClientOS(h, nil), "X-Stainless-OS=%q", tc.header)
		}
	})

	t.Run("unrecognized X-Stainless-OS is fail-closed and never trusts UA or body", func(t *testing.T) {
		for _, bad := range []string{"FreeBSD", "Android", "iOS", "Other", "Unknown", "OpenBSD"} {
			h := http.Header{}
			h.Set("X-Stainless-OS", bad)
			h.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
			body := []byte(`{"system":"<system-reminder>\nPlatform: win32\n</system-reminder>"}`)
			require.Equal(t, "", DetectClientOS(h, body), "X-Stainless-OS=%q must not fall back", bad)
		}
	})

	t.Run("conflicting multiple X-Stainless-OS headers fail closed", func(t *testing.T) {
		h := http.Header{}
		h.Add("X-Stainless-OS", "Windows")
		h.Add("X-Stainless-OS", "Linux")
		h.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
		require.Equal(t, "", DetectClientOS(h, nil))
	})

	t.Run("X-Stainless-OS overrides conflicting User-Agent", func(t *testing.T) {
		h := http.Header{}
		h.Set("X-Stainless-OS", "MacOS")
		h.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
		require.Equal(t, ClientOSMacOS, DetectClientOS(h, nil))
	})

	t.Run("fallback 1 User-Agent when X-Stainless-OS is absent or empty", func(t *testing.T) {
		cases := []struct {
			ua   string
			want string
		}{
			{"Mozilla/5.0 (Windows NT 10.0; Win64; x64)", ClientOSWindows},
			{"my-client/1.0 (Win64; x64)", ClientOSWindows},
			{"node-sdk (win32)", ClientOSWindows},
			{"codex_cli_rs/0.2.0 (Windows 10.0.22631; x86_64)", ClientOSWindows},
			{"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)", ClientOSMacOS},
			{"codex_cli_rs/0.2.0 (Mac OS 15.1; arm64)", ClientOSMacOS},
			{"my-app/1.0 (Darwin/24.1.0)", ClientOSMacOS},
			{"my-app/1.0 (macOS 14.5)", ClientOSMacOS},
			{"Mozilla/5.0 (X11; Linux x86_64)", ClientOSLinux},
			{"curl/8.5.0 (x86_64-pc-linux-gnu)", ClientOSLinux},
			// Mobile and unsupported UAs must NOT falsely match macOS or Linux
			{"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15", ""},
			{"Mozilla/5.0 (iPad; CPU OS 17_0 like Mac OS X) AppleWebKit/605.1.15", ""},
			{"Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36", ""},
			{"Mozilla/5.0 (X11; CrOS x86_64 14541.0.0)", ""},
			{"Mozilla/5.0 (X11; FreeBSD amd64)", ""},
			{"linuxdo-bot/1.0", ""},
		}
		for _, tc := range cases {
			h := http.Header{}
			h.Set("X-Stainless-OS", "   ")
			h.Set("User-Agent", tc.ua)
			require.Equal(t, tc.want, DetectClientOS(h, nil), "UA=%q", tc.ua)
		}
	})

	t.Run("mobile User-Agent does not fall back to body hint", func(t *testing.T) {
		body := []byte(`{"messages":[{"role":"user","content":"<system-reminder>\nPlatform: darwin\n</system-reminder>"}]}`)
		for _, ua := range []string{
			"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X)",
			"Mozilla/5.0 (iPad; CPU OS 17_0 like Mac OS X)",
			"Mozilla/5.0 (Linux; Android 14; Pixel 8)",
		} {
			h := http.Header{}
			h.Set("User-Agent", ua)
			require.Equal(t, "", DetectClientOS(h, body), "mobile UA=%q must fail closed", ua)
		}
	})

	t.Run("fallback 2 bounded body environment hint without mutating raw bytes", func(t *testing.T) {
		cases := []struct {
			name string
			body string
			want string
		}{
			{"win32", `{"model":"claude-sonnet-4-6","system":"<system-reminder>\nPlatform: win32\n</system-reminder>"}`, ClientOSWindows},
			{"darwin", `{"model":"claude-sonnet-4-6","system":"Here is env:\nPlatform: darwin\n"}`, ClientOSMacOS},
			{"linux", `{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"<env>\nPlatform: linux\n</env>"}]}`, ClientOSLinux},
			{"large body with trailing hint", `{"model":"claude-sonnet-4-6","pad":"` + strings.Repeat("a", 90*1024) + `","tail":"Platform: win32\n"}`, ClientOSWindows},
			{"no hint", `{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hello"}]}`, ""},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				raw := []byte(tc.body)
				orig := append([]byte(nil), raw...)
				h := http.Header{}
				h.Set("User-Agent", "claude-cli/2.1.7 (external, cli)")
				require.Equal(t, tc.want, DetectClientOS(h, raw))
				require.True(t, bytes.Equal(orig, raw), "raw body bytes must not be mutated")
			})
		}
	})
}

func TestGroupAllowsClientOS(t *testing.T) {
	unrestricted := &Group{ID: 1, AllowedClientOS: nil}
	for _, osName := range []string{ClientOSWindows, ClientOSMacOS, ClientOSLinux, ""} {
		require.True(t, unrestricted.AllowsClientOS(osName))
	}

	winOnly := &Group{ID: 2, AllowedClientOS: []string{ClientOSWindows}}
	require.True(t, winOnly.AllowsClientOS(ClientOSWindows))
	require.False(t, winOnly.AllowsClientOS(ClientOSMacOS))
	require.False(t, winOnly.AllowsClientOS(ClientOSLinux))
	require.False(t, winOnly.AllowsClientOS(""))

	winAndMac := &Group{ID: 3, AllowedClientOS: []string{ClientOSMacOS, ClientOSWindows}}
	require.True(t, winAndMac.AllowsClientOS(ClientOSWindows))
	require.True(t, winAndMac.AllowsClientOS(ClientOSMacOS))
	require.False(t, winAndMac.AllowsClientOS(ClientOSLinux))
	require.False(t, winAndMac.AllowsClientOS(""))
}

type countingAccountRepoForClientOS struct {
	*mockAccountRepoForPlatform
	called int
}

func (c *countingAccountRepoForClientOS) ListSchedulableByGroupIDAndPlatform(ctx context.Context, groupID int64, platform string) ([]Account, error) {
	c.called++
	return c.mockAccountRepoForPlatform.ListSchedulableByGroupIDAndPlatform(ctx, groupID, platform)
}

func (c *countingAccountRepoForClientOS) ListSchedulableByGroupIDAndPlatforms(ctx context.Context, groupID int64, platforms []string) ([]Account, error) {
	c.called++
	return c.mockAccountRepoForPlatform.ListSchedulableByGroupIDAndPlatforms(ctx, groupID, platforms)
}

func TestGatewayService_SelectAccountEnforcesClientOSIncludingFallbackGroup(t *testing.T) {
	primaryID := int64(10)
	fallbackID := int64(20)

	groups := map[int64]*Group{
		primaryID: {
			ID:              primaryID,
			Name:            "claude-only-primary",
			Platform:        PlatformAnthropic,
			Status:          StatusActive,
			Hydrated:        true,
			ClaudeCodeOnly:  true,
			FallbackGroupID: &fallbackID,
		},
		fallbackID: {
			ID:              fallbackID,
			Name:            "windows-fallback",
			Platform:        PlatformAnthropic,
			Status:          StatusActive,
			Hydrated:        true,
			AllowedClientOS: []string{ClientOSWindows},
		},
	}

	baseAccRepo := &mockAccountRepoForPlatform{
		accounts: []Account{
			{ID: 101, Platform: PlatformAnthropic, Priority: 1, Status: StatusActive, Schedulable: true},
		},
		accountsByID: map[int64]*Account{},
	}
	baseAccRepo.accountsByID[101] = &baseAccRepo.accounts[0]
	accRepo := &countingAccountRepoForClientOS{mockAccountRepoForPlatform: baseAccRepo}
	groupRepo := &mockGroupRepoForGateway{groups: groups}

	svc := &GatewayService{
		accountRepo: accRepo,
		groupRepo:   groupRepo,
		cfg:         testConfig(),
	}

	// Non-Claude-Code request on macOS falls back to group 20 (windows-only) -> rejected BEFORE accountRepo!
	ctxMac := WithClientOS(context.Background(), ClientOSMacOS)
	sel, err := svc.SelectAccountWithLoadAwareness(ctxMac, &primaryID, "", "claude-sonnet-4-6", nil, "", 1)
	require.ErrorIs(t, err, ErrClientOSNotAllowed)
	require.Nil(t, sel)
	require.Zero(t, accRepo.called, "must reject before listing/selecting accounts")

	// Direct selection on windows-only group with missing client OS -> rejected BEFORE accountRepo!
	sel, err = svc.SelectAccountWithLoadAwareness(context.Background(), &fallbackID, "", "claude-sonnet-4-6", nil, "", 1)
	require.ErrorIs(t, err, ErrClientOSNotAllowed)
	require.Nil(t, sel)
	require.Zero(t, accRepo.called, "must reject before listing/selecting accounts")

	// Non-Claude-Code request on Windows falls back to group 20 -> allowed and selects account!
	ctxWin := WithClientOS(context.Background(), ClientOSWindows)
	sel, err = svc.SelectAccountWithLoadAwareness(ctxWin, &primaryID, "", "claude-sonnet-4-6", nil, "", 1)
	require.NoError(t, err)
	require.NotNil(t, sel)
	require.Positive(t, accRepo.called)
}
