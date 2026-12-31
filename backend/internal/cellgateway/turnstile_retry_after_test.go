//go:build unit

package cellgateway

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestDownstreamRetryAfterMaxSeconds_HonorsConfig(t *testing.T) {
	t.Run("configured_positive_cap", func(t *testing.T) {
		cfg := &config.Config{}
		cfg.Gateway.RetryAfterMaxSeconds = 42
		gw := NewGateway(cfg, NewMemCellLedgerAdapter(), nil)
		require.Equal(t, 42, gw.downstreamRetryAfterMaxSeconds())

		cfgHigh := &config.Config{}
		cfgHigh.Gateway.RetryAfterMaxSeconds = 600
		gwHigh := NewGateway(cfgHigh, NewMemCellLedgerAdapter(), nil)
		require.Equal(t, 600, gwHigh.downstreamRetryAfterMaxSeconds())
	})

	t.Run("fallback_default_when_unset_or_non_positive", func(t *testing.T) {
		var nilGW *Gateway
		require.Equal(t, defaultRetryAfterMaxSeconds, nilGW.downstreamRetryAfterMaxSeconds())

		gwNilCfg := NewGateway(nil, NewMemCellLedgerAdapter(), nil)
		require.Equal(t, defaultRetryAfterMaxSeconds, gwNilCfg.downstreamRetryAfterMaxSeconds())

		cfgZero := &config.Config{}
		gwZero := NewGateway(cfgZero, NewMemCellLedgerAdapter(), nil)
		require.Equal(t, defaultRetryAfterMaxSeconds, gwZero.downstreamRetryAfterMaxSeconds())

		cfgNeg := &config.Config{}
		cfgNeg.Gateway.RetryAfterMaxSeconds = -15
		gwNeg := NewGateway(cfgNeg, NewMemCellLedgerAdapter(), nil)
		require.Equal(t, defaultRetryAfterMaxSeconds, gwNeg.downstreamRetryAfterMaxSeconds())
	})

	t.Run("writeSelectionError_caps_retry_after_header_to_configured_max", func(t *testing.T) {
		now := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
		ledger := NewMemCellLedgerAdapter()
		ledger.SetNow(func() time.Time { return now })

		cfg := &config.Config{}
		cfg.Gateway.RetryAfterMaxSeconds = 42
		gw := NewGateway(cfg, ledger, nil)

		rec := httptest.NewRecorder()
		gw.writeSelectionError(SegmentRequest{Response: rec}, &CooldownError{
			State: "rate_limited",
			Until: now.Add(10 * time.Minute),
		})
		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		require.Equal(t, "42", rec.Header().Get("Retry-After"))

		recOverloaded := httptest.NewRecorder()
		gw.writeSelectionError(SegmentRequest{Response: recOverloaded}, &CooldownError{
			State: "overloaded",
			Until: now.Add(10 * time.Minute),
		})
		require.Equal(t, 529, recOverloaded.Code)
		require.Equal(t, "42", recOverloaded.Header().Get("Retry-After"))
	})
}
