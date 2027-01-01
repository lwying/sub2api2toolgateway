//go:build unit

package repository

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/stretchr/testify/require"
)

func TestToServiceSyncInputPreservesEgressCorrelationAndFingerprint(t *testing.T) {
	authMode := "login"
	enter := 85.0
	exit := 75.0
	fp := &cellgateway.CellEgressFingerprint{
		EgressIPHash:       "f730419d7aaf0ff1",
		IPv4Slash24Hash:    "a66bf31d1e32ebd4",
		IPv4Slash16Hash:    "456e574dfd1b7879",
		ASN:                "AS7459",
		GeoTimezone:        "America/New_York",
		ConfiguredTimezone: "America/New_York",
		FirstStartTime:     "2026-12-30T04:13:49Z",
	}
	corr := &cellgateway.CellEgressCorrelation{
		Severity: cellgateway.EgressCorrelationSeverityCritical,
		Reasons: []string{
			cellgateway.EgressReasonSameIPv4Slash24,
			cellgateway.EgressReasonSameASNCluster,
		},
		PeerCellIDs: []string{"cell-04"},
	}

	batch := &cellgateway.NodeSyncBatch{
		SchemaVersion:          1,
		NodeID:                 "us-node-01",
		IngressBaseURL:         "https://tool-gateway.example.com",
		TargetGroupID:          1,
		StickyOnlyEnterPercent: &enter,
		StickyOnlyExitPercent:  &exit,
		Cells: []cellgateway.NodeSyncCellInput{
			{
				CellID:                 "cell-02",
				Name:                   "hk-login-01",
				AuthMode:               &authMode,
				ConfigGeneration:       18,
				StickyOnlyEnterPercent: &enter,
				StickyOnlyExitPercent:  &exit,
				EgressFingerprint:      fp,
				EgressCorrelation:      corr,
			},
		},
	}

	svcIn := toServiceSyncInput(batch)
	require.NotNil(t, svcIn)
	require.Len(t, svcIn.Cells, 1)

	got := svcIn.Cells[0]
	require.Equal(t, fp, got.EgressFingerprint, "toServiceSyncInput must preserve EgressFingerprint for Postgres sync persistence")
	require.Equal(t, corr, got.EgressCorrelation, "toServiceSyncInput must preserve EgressCorrelation for Postgres sync persistence")

	// Also prove the resulting Projection emits both extra keys for accounts.extra.
	patch := got.Projection()
	require.NotNil(t, patch[cellgateway.EgressFingerprintExtraKey], "Projection must include egress_fingerprint")
	require.NotNil(t, patch[cellgateway.EgressCorrelationExtraKey], "Projection must include egress_correlation")
}
