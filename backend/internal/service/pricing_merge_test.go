package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func countPricingDriftWarnLogs(sink *inMemoryLogSink) []string {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	var msgs []string
	for _, ev := range sink.events {
		if ev != nil && ev.Level == "warn" {
			msgs = append(msgs, ev.Message)
		}
	}
	return msgs
}

func TestLogPricingDrifts_AggregatedSummary(t *testing.T) {
	t.Run("zero_drifts_logs_nothing", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		logPricingDrifts(nil)
		logPricingDrifts([]pricingDrift{})

		require.Empty(t, countPricingDriftWarnLogs(logSink))
	})

	t.Run("up_to_five_drifts_logs_single_summary_with_all_entries", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		drifts := []pricingDrift{
			{Model: "claude-sonnet-5", Field: "cache_read_input_token_cost", EmbeddedValue: 1e-7, RemoteValue: 2e-7},
			{Model: "claude-opus-5-6", Field: "input_cost_per_token_priority", EmbeddedValue: 8e-6, RemoteValue: "missing"},
			{Model: "claude-opus-5-6", Field: "output_cost_per_token_priority", EmbeddedValue: 4e-5, RemoteValue: "missing"},
		}
		logPricingDrifts(drifts)

		warns := countPricingDriftWarnLogs(logSink)
		require.Len(t, warns, 1)
		msg := warns[0]
		require.Contains(t, msg, "[Pricing] Warning: remote catalog drift kept embedded baseline")
		require.Contains(t, msg, "drifts=3")
		require.Contains(t, msg, "models=2")
		require.Contains(t, msg, "claude-sonnet-5.cache_read_input_token_cost(1e-07->2e-07)")
		require.Contains(t, msg, "claude-opus-5-6.input_cost_per_token_priority(8e-06->missing)")
		require.Contains(t, msg, "claude-opus-5-6.output_cost_per_token_priority(4e-05->missing)")
		require.NotContains(t, msg, "... +")
	})

	t.Run("exactly_five_drifts_logs_all_without_overflow_suffix", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		drifts := []pricingDrift{
			{Model: "m1", Field: "f1", EmbeddedValue: 1, RemoteValue: 10},
			{Model: "m1", Field: "f2", EmbeddedValue: 2, RemoteValue: 20},
			{Model: "m2", Field: "f3", EmbeddedValue: 3, RemoteValue: 30},
			{Model: "m2", Field: "f4", EmbeddedValue: 4, RemoteValue: 40},
			{Model: "m3", Field: "f5", EmbeddedValue: 5, RemoteValue: 50},
		}
		logPricingDrifts(drifts)

		warns := countPricingDriftWarnLogs(logSink)
		require.Len(t, warns, 1)
		msg := warns[0]
		require.Contains(t, msg, "drifts=5")
		require.Contains(t, msg, "models=3")
		require.Contains(t, msg, "m3.f5(5->50)")
		require.NotContains(t, msg, "... +")
	})

	t.Run("more_than_five_drifts_logs_single_bounded_summary", func(t *testing.T) {
		logSink, restore := captureStructuredLog(t)
		defer restore()

		drifts := []pricingDrift{
			{Model: "model-a", Field: "f1", EmbeddedValue: 1, RemoteValue: 10},
			{Model: "model-a", Field: "f2", EmbeddedValue: 2, RemoteValue: "missing"},
			{Model: "model-b", Field: "f3", EmbeddedValue: 3, RemoteValue: 30},
			{Model: "model-b", Field: "f4", EmbeddedValue: 4, RemoteValue: 40},
			{Model: "model-c", Field: "f5", EmbeddedValue: 5, RemoteValue: 50},
			{Model: "model-c", Field: "f6", EmbeddedValue: 6, RemoteValue: 60},
			{Model: "model-d", Field: "f7", EmbeddedValue: 7, RemoteValue: 70},
			{Model: "model-d", Field: "f8", EmbeddedValue: 8, RemoteValue: 80},
		}
		logPricingDrifts(drifts)

		warns := countPricingDriftWarnLogs(logSink)
		require.Len(t, warns, 1)
		msg := warns[0]
		require.Contains(t, msg, "[Pricing] Warning: remote catalog drift kept embedded baseline")
		require.Contains(t, msg, "drifts=8")
		require.Contains(t, msg, "models=4")
		require.Contains(t, msg, "model-a.f1(1->10)")
		require.Contains(t, msg, "model-a.f2(2->missing)")
		require.Contains(t, msg, "model-b.f3(3->30)")
		require.Contains(t, msg, "model-b.f4(4->40)")
		require.Contains(t, msg, "model-c.f5(5->50)")
		require.Contains(t, msg, "... +3 more")
		require.NotContains(t, msg, "model-c.f6")
		require.NotContains(t, msg, "model-d.f7")
		require.NotContains(t, msg, "model-d.f8")
	})
}
