package cellgateway

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/stretchr/testify/require"
)

type stubEncryptorPLRT08 struct{}

func (stubEncryptorPLRT08) Encrypt(plaintext string) (string, error) { return "enc:" + plaintext, nil }
func (stubEncryptorPLRT08) Decrypt(ciphertext string) (string, error) {
	return ciphertext[len("enc:"):], nil
}

func TestPLRT08_WireSchemaProjectionAndRedaction(t *testing.T) {
	raw := `{
		"cell_id": "cell-02",
		"name": "node-1/cell-02",
		"auth_mode": "login",
		"egress_fingerprint": {
			"egress_ip_hash": "E3B0C44298FC",
			"ipv4_slash24_hash": "9f86d081884c",
			"ipv4_slash16_hash": "4b227777d4dd",
			"asn": "as7459",
			"geo_timezone": "America/New_York",
			"configured_timezone": "America/Los_Angeles",
			"first_start_time": "2026-12-30T04:13:49Z"
		},
		"egress_correlation": {
			"severity": "critical",
			"reasons": ["same_ipv4_slash24", "unknown_reason", "same_asn_cluster"],
			"peer_cell_ids": ["cell-04", "user:pass@proxy.example", "cell-04"]
		}
	}`

	var cell NodeSyncCellInput
	require.NoError(t, json.Unmarshal([]byte(raw), &cell))
	require.NotNil(t, cell.EgressFingerprint)
	require.NotNil(t, cell.EgressCorrelation)

	patch := cell.Projection()
	fpMap, ok := patch[EgressFingerprintExtraKey].(map[string]any)
	require.True(t, ok, "Projection() must persist egress_fingerprint")
	require.Equal(t, "e3b0c44298fc", fpMap["egress_ip_hash"])
	require.Equal(t, "9f86d081884c", fpMap["ipv4_slash24_hash"])
	require.Equal(t, "4b227777d4dd", fpMap["ipv4_slash16_hash"])
	require.Equal(t, "AS7459", fpMap["asn"])
	require.Equal(t, "America/New_York", fpMap["geo_timezone"])
	require.Equal(t, "America/Los_Angeles", fpMap["configured_timezone"])
	require.Equal(t, "2026-12-30T04:13:49Z", fpMap["first_start_time"])

	corrMap, ok := patch[EgressCorrelationExtraKey].(map[string]any)
	require.True(t, ok, "Projection() must persist egress_correlation")
	require.Equal(t, EgressCorrelationSeverityCritical, corrMap["severity"])
	require.Equal(t, []string{EgressReasonSameIPv4Slash24, EgressReasonSameASNCluster}, corrMap["reasons"])
	require.Equal(t, []string{"cell-04"}, corrMap["peer_cell_ids"], "proxy creds / duplicate peers must be redacted")

	// ManagedExtraKeys must protect egress_fingerprint and egress_correlation from admin extra overwrites.
	require.Contains(t, ManagedExtraKeys, EgressFingerprintExtraKey)
	require.Contains(t, ManagedExtraKeys, EgressCorrelationExtraKey)
}

func TestPLRT08_FleetEgressCorrelationClusteringAndZeroBlocking(t *testing.T) {
	baseTime := time.Date(2026, 12, 30, 4, 10, 0, 0, time.UTC)

	// 6 login Cells across 2 nodes sharing traffic group 10:
	// - cell-01: independent AS6079 -> ok
	// - cell-02, cell-04: AS7459, same /16, SAME /24 -> critical (same_ipv4_slash24 + warning cluster reasons)
	// - cell-03, cell-05, cell-06: AS7459, same /16, distinct /24s -> warning (same_asn_cluster, same_ipv4_slash16_cluster, batch_onboarding_cluster)
	entries := []FleetEgressEntry{
		{
			AccountID: 1, CellID: "cell-01", NodeID: "node-a", GroupIDs: []int64{10}, AuthMode: "login", Active: true,
			Fingerprint: &CellEgressFingerprint{
				EgressIPHash: "ip01", IPv4Slash24Hash: "s24_01", IPv4Slash16Hash: "s16_01",
				ASN: "AS6079", GeoTimezone: "America/New_York", ConfiguredTimezone: "America/New_York",
				FirstStartTime: baseTime.Format(time.RFC3339),
			},
		},
		{
			AccountID: 2, CellID: "cell-02", NodeID: "node-a", GroupIDs: []int64{10}, AuthMode: "login", Active: true,
			Fingerprint: &CellEgressFingerprint{
				EgressIPHash: "ip02", IPv4Slash24Hash: "s24_shared", IPv4Slash16Hash: "s16_shared",
				ASN: "AS7459", GeoTimezone: "America/New_York", ConfiguredTimezone: "America/New_York",
				FirstStartTime: baseTime.Add(2 * time.Minute).Format(time.RFC3339),
			},
		},
		{
			AccountID: 3, CellID: "cell-03", NodeID: "node-a", GroupIDs: []int64{10}, AuthMode: "login", Active: true,
			Fingerprint: &CellEgressFingerprint{
				EgressIPHash: "ip03", IPv4Slash24Hash: "s24_03", IPv4Slash16Hash: "s16_shared",
				ASN: "AS7459", GeoTimezone: "America/New_York", ConfiguredTimezone: "America/New_York",
				FirstStartTime: baseTime.Add(5 * time.Minute).Format(time.RFC3339),
			},
		},
		{
			AccountID: 4, CellID: "cell-04", NodeID: "node-b", GroupIDs: []int64{10}, AuthMode: "login", Active: true,
			Fingerprint: &CellEgressFingerprint{
				EgressIPHash: "ip04", IPv4Slash24Hash: "s24_shared", IPv4Slash16Hash: "s16_shared",
				ASN: "AS7459", GeoTimezone: "America/New_York", ConfiguredTimezone: "America/New_York",
				FirstStartTime: baseTime.Add(8 * time.Minute).Format(time.RFC3339),
			},
		},
		{
			AccountID: 5, CellID: "cell-05", NodeID: "node-b", GroupIDs: []int64{10}, AuthMode: "login", Active: true,
			Fingerprint: &CellEgressFingerprint{
				EgressIPHash: "ip05", IPv4Slash24Hash: "s24_05", IPv4Slash16Hash: "s16_shared",
				ASN: "AS7459", GeoTimezone: "America/New_York", ConfiguredTimezone: "America/New_York",
				FirstStartTime: baseTime.Add(45 * time.Minute).Format(time.RFC3339),
			},
		},
		{
			AccountID: 6, CellID: "cell-06", NodeID: "node-b", GroupIDs: []int64{10}, AuthMode: "login", Active: true,
			Fingerprint: &CellEgressFingerprint{
				EgressIPHash: "ip06", IPv4Slash24Hash: "s24_06", IPv4Slash16Hash: "s16_shared",
				ASN: "AS7459", GeoTimezone: "America/New_York", ConfiguredTimezone: "America/New_York",
				FirstStartTime: baseTime.Add(90 * time.Minute).Format(time.RFC3339),
			},
		},
	}

	got := ComputeFleetEgressCorrelation(entries)

	require.Equal(t, EgressCorrelationSeverityOK, got[1].Severity)
	require.Empty(t, got[1].Reasons)
	require.Empty(t, got[1].PeerCellIDs)

	for _, id := range []int64{2, 4} {
		require.Equal(t, EgressCorrelationSeverityCritical, got[id].Severity, "account %d must be critical", id)
		require.Contains(t, got[id].Reasons, EgressReasonSameIPv4Slash24)
		require.Contains(t, got[id].Reasons, EgressReasonSameASNCluster)
		require.Contains(t, got[id].Reasons, EgressReasonSameIPv4Slash16Cluster)
		require.Contains(t, got[id].Reasons, EgressReasonBatchOnboardingCluster)
	}
	require.Contains(t, got[2].PeerCellIDs, "cell-04")
	require.Contains(t, got[4].PeerCellIDs, "cell-02")

	for _, id := range []int64{3, 5, 6} {
		require.Equal(t, EgressCorrelationSeverityWarning, got[id].Severity, "account %d must be warning", id)
		require.NotContains(t, got[id].Reasons, EgressReasonSameIPv4Slash24)
		require.Contains(t, got[id].Reasons, EgressReasonSameASNCluster)
		require.Contains(t, got[id].Reasons, EgressReasonSameIPv4Slash16Cluster)
	}
	// cell-03 was within 30m of cell-02 and cell-04 (3 cells in 8m window).
	require.Contains(t, got[3].Reasons, EgressReasonBatchOnboardingCluster)
	// cell-05 and cell-06 started 45m and 90m later (no 30m window with >=3 cells).
	require.NotContains(t, got[5].Reasons, EgressReasonBatchOnboardingCluster)
	require.NotContains(t, got[6].Reasons, EgressReasonBatchOnboardingCluster)
}

func TestPLRT08_SyncDefaultsWarmupInterceptAndPreservesExplicitFalse(t *testing.T) {
	ctx := context.Background()
	ledger := NewMemCellLedgerAdapter()
	ledger.PutGroup(MemGroup{ID: 10, Platform: domain.PlatformAnthropic, Name: "pro-group"})

	loginMode := "login"
	envMode := "env"
	nodeSched := true

	receipt, err := ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
		SchemaVersion:  1,
		NodeID:         "node-a",
		IngressBaseURL: "https://node-a.example:8443",
		TargetGroupID:  10,
		Cells: []NodeSyncCellInput{
			{
				CellID: "cell-login", Name: "node-a/cell-login", APIKey: "sk-login",
				AuthMode: &loginMode, NodeSchedulable: &nodeSched, FreshEmptyVolume: true,
				EgressCorrelation: &CellEgressCorrelation{
					Severity:    EgressCorrelationSeverityCritical,
					Reasons:     []string{EgressReasonSameEgressIP},
					PeerCellIDs: []string{"cell-peer"},
				},
			},
			{
				CellID: "cell-env", Name: "node-a/cell-env", APIKey: "sk-env",
				AuthMode: &envMode, NodeSchedulable: &nodeSched, FreshEmptyVolume: true,
			},
		},
	}, stubEncryptorPLRT08{})
	require.NoError(t, err)
	require.Equal(t, 2, receipt.Created)

	loginAcc, err := ledger.GetAccount(ctx, receipt.Items[0].AccountID)
	require.NoError(t, err)
	require.True(t, loginAcc.IsInterceptWarmupEnabled(), "newly synced login Cell must default intercept_warmup_requests = true")
	require.True(t, receipt.Items[0].Admitted, "critical egress correlation must NOT block admission")
	require.True(t, loginAcc.Admits(CellPost{New: true, Model: "claude-sonnet-4-5"}, time.Now(), false), "critical egress correlation must NOT block scheduling")

	envAcc, err := ledger.GetAccount(ctx, receipt.Items[1].AccountID)
	require.NoError(t, err)
	require.False(t, envAcc.IsInterceptWarmupEnabled(), "env Cell must not be forced to intercept_warmup_requests = true")

	// Simulate admin explicitly disabling intercept_warmup_requests = false.
	loginAcc.Credentials["intercept_warmup_requests"] = false
	ledger.PutAccount(*loginAcc)

	// Next 3s /cells/sync must NOT flip explicit false back to true.
	_, err = ledger.SyncNodeBatch(ctx, &NodeSyncBatch{
		SchemaVersion:  1,
		NodeID:         "node-a",
		IngressBaseURL: "https://node-a.example:8443",
		TargetGroupID:  10,
		SnapshotOnly:   true,
		Cells: []NodeSyncCellInput{
			{
				CellID: "cell-login", Name: "node-a/cell-login",
				AuthMode: &loginMode, NodeSchedulable: &nodeSched, Revision: 2,
			},
		},
	}, stubEncryptorPLRT08{})
	require.NoError(t, err)

	afterSync, err := ledger.GetAccount(ctx, loginAcc.ID)
	require.NoError(t, err)
	val, exists := afterSync.Credentials["intercept_warmup_requests"]
	require.True(t, exists, "explicit false key must remain present after sync")
	require.Equal(t, false, val, "sync must NOT rebound explicit false back to true")
}

func TestPLRT08_CrossNodeSameCellIDCollisionAndInactiveClearance(t *testing.T) {
	// 1. Cross-node same-cell_id (node-a/cell-01 vs node-b/cell-01) must retain peer_cell_ids!
	entries := []FleetEgressEntry{
		{
			AccountID: 101, CellID: "cell-01", NodeID: "node-a", GroupIDs: []int64{10}, AuthMode: "login", Active: true,
			Fingerprint: &CellEgressFingerprint{EgressIPHash: "shared_ip", IPv4Slash24Hash: "shared_24"},
		},
		{
			AccountID: 202, CellID: "cell-01", NodeID: "node-b", GroupIDs: []int64{10}, AuthMode: "login", Active: true,
			Fingerprint: &CellEgressFingerprint{EgressIPHash: "shared_ip", IPv4Slash24Hash: "shared_24"},
		},
	}
	got := ComputeFleetEgressCorrelation(entries)
	require.Equal(t, EgressCorrelationSeverityCritical, got[101].Severity)
	require.Equal(t, EgressCorrelationSeverityCritical, got[202].Severity)
	require.Equal(t, []string{"cell-01"}, got[101].PeerCellIDs, "cross-node sibling with same cell_id must not be dropped")
	require.Equal(t, []string{"cell-01"}, got[202].PeerCellIDs, "cross-node sibling with same cell_id must not be dropped")

	// 2. Projection clears egress_fingerprint/egress_correlation on disabled/retired or env Cells.
	disabledReason := "disabled"
	envMode := "env"
	for _, tc := range []struct {
		name string
		cell NodeSyncCellInput
	}{
		{"disabled_cell", NodeSyncCellInput{CellID: "cell-01", NodeReason: &disabledReason}},
		{"env_cell", NodeSyncCellInput{CellID: "cell-01", AuthMode: &envMode}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patch := tc.cell.Projection()
			vFP, hasFP := patch[EgressFingerprintExtraKey]
			require.True(t, hasFP)
			require.Nil(t, vFP)
			vCorr, hasCorr := patch[EgressCorrelationExtraKey]
			require.True(t, hasCorr)
			require.Nil(t, vCorr)
		})
	}
}
