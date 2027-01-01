//go:build integration

package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestToolGatewaySyncPostgres(t *testing.T) {
	ctx := t.Context()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)
	group := mustCreateGroup(t, integrationEntClient, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	other := mustCreateGroup(t, integrationEntClient, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, other.ID)
	r := newAccountRepositoryWithSQL(integrationEntClient, integrationDB, nil)
	r2 := newAccountRepositoryWithSQL(integrationEntClient, integrationDB, nil)
	enc, err := NewAESEncryptor(&config.Config{Totp: config.TotpConfig{EncryptionKey: strings.Repeat("42", 32)}})
	require.NoError(t, err)
	node := uuid.NewString()
	url := "https://" + node + ".example"
	ready := true
	off := false
	batch := service.ToolGatewaySyncInput{SchemaVersion: 1, NodeID: node, IngressBaseURL: url, TargetGroupID: group.ID, Cells: []service.ToolGatewaySyncCellInput{{CellID: "c1", Name: "first", APIKey: "fixture-one", Concurrency: 2, Schedulable: &off}, {CellID: "c2", Name: "second", APIKey: "fixture-two", Schedulable: &ready}, {CellID: "c3", Name: "third", APIKey: "fixture-three", Schedulable: &ready}}}
	// Two independent repository instances start the same registration simultaneously.
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, 2)
	for _, repo := range []*accountRepository{r, r2} {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; _, e := repo.ApplyToolGatewaySync(ctx, &batch, enc); errs <- e }()
	}
	close(start)
	wg.Wait()
	close(errs)
	for e := range errs {
		require.NoError(t, e)
	}
	var count int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select count(*) from accounts where extra->>'node_id'=$1`, node).Scan(&count))
	require.Equal(t, 3, count)
	var id int64
	var credential []byte
	var digest string
	var sched bool
	read := func() {
		t.Helper()
		require.NoError(t, integrationDB.QueryRowContext(ctx, `select id,credentials::text,encode(tool_gateway_target_digest(credentials,extra),'hex'),schedulable AND COALESCE((extra->>'node_schedulable')::boolean,true) from accounts where extra->>'node_id'=$1 and extra->>'cell_id'='c1'`, node).Scan(&id, &credential, &digest, &sched))
	}
	read()
	require.False(t, sched)
	if strings.Contains(string(credential), "fixture-one") {
		t.Fatal("plaintext persisted")
	}
	require.Equal(t, service.CellTargetDigest(url, "c1", "fixture-one"), digest)
	before := digest
	var fields map[string]string
	require.NoError(t, json.Unmarshal(credential, &fields))
	opened, err := enc.Decrypt(fields["cell_key_ciphertext"])
	require.NoError(t, err)
	if opened != "fixture-one" {
		t.Fatal("wrong decrypted key")
	}
	_, err = integrationDB.ExecContext(ctx, `update accounts set temp_unschedulable_until=now()+interval '1 hour',
		extra=extra||'{"route_auth_failed":true,"route_auth_failed_at":"2000-01-01T00:00:00Z"}'::jsonb where id=$1`, id)
	require.NoError(t, err)
	accountRepo := NewAccountRepository(integrationEntClient, integrationDB, nil)
	unchanged := batch
	unchanged.Cells = batch.Cells[:1]
	unchangedResult, err := r.ApplyToolGatewaySync(ctx, &unchanged, enc)
	require.NoError(t, err)
	require.False(t, unchangedResult.Items[0].CredentialUpdated)
	account, err := accountRepo.GetByID(ctx, id)
	require.NoError(t, err)
	require.True(t, account.CellRouteAuthFailed())
	_, err = integrationDB.ExecContext(ctx, `UPDATE accounts SET credentials=
		(credentials-'cell_key_ciphertext'-'cell_key_sha256'-'cell_target_digest')||'{"api_key":"fixture-one"}'::jsonb
		WHERE id=$1`, id)
	require.NoError(t, err)
	sealedResult, err := r.ApplyToolGatewaySync(ctx, &unchanged, enc)
	require.NoError(t, err)
	require.True(t, sealedResult.Items[0].CredentialUpdated)
	account, err = accountRepo.GetByID(ctx, id)
	require.NoError(t, err)
	require.True(t, account.CellRouteAuthFailed())
	status := batch
	status.Cells = []service.ToolGatewaySyncCellInput{{CellID: "c1", Name: "must-not-rename", Schedulable: &ready, Reason: "ready"}}
	rot := batch
	rot.Cells = []service.ToolGatewaySyncCellInput{{CellID: "c1", Name: "first", Concurrency: 2, APIKey: "fixture-rotated", Schedulable: &ready}}
	done := make(chan error, 1)
	go func() { _, e := r.ApplyToolGatewaySync(ctx, &status, nil); done <- e }()
	rotated, err := r2.ApplyToolGatewaySync(ctx, &rot, enc)
	require.NoError(t, err)
	require.True(t, rotated.Items[0].CredentialUpdated)
	require.NoError(t, <-done)
	account, err = accountRepo.GetByID(ctx, id)
	require.NoError(t, err)
	require.False(t, account.CellRouteAuthFailed())
	read()
	require.True(t, sched)
	require.NotEqual(t, before, digest)
	require.Equal(t, service.CellTargetDigest(url, "c1", "fixture-rotated"), digest)
	var preserved bool
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select name='first' and concurrency=2 and temp_unschedulable_until>now() from accounts where id=$1`, id).Scan(&preserved))
	require.True(t, preserved)
	raw, _ := hex.DecodeString(digest)
	var admitted bool
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select exists(select 1 from tool_gateway_cell_admissions where account_id=$1 and target_digest=$2)`, id, raw).Scan(&admitted))
	require.False(t, admitted)
	// Per-cell group ownership: syncing an existing Cell under a different default
	// TargetGroupID succeeds without 409 and preserves its sub2api group binding.
	otherGroupSync := status
	otherGroupSync.TargetGroupID = other.ID
	_, err = r.ApplyToolGatewaySync(ctx, &otherGroupSync, nil)
	require.NoError(t, err)
	var keptOriginalGroup bool
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select array(select group_id from account_groups where account_id=$1 order by group_id) = ARRAY[$2::bigint]`, id, group.ID).Scan(&keptOriginalGroup))
	require.True(t, keptOriginalGroup)
	// Key rotation under a different TargetGroupID also preserves existing group binding.
	rotOtherGroup := rot
	rotOtherGroup.TargetGroupID = other.ID
	_, err = r.ApplyToolGatewaySync(ctx, &rotOtherGroup, enc)
	require.NoError(t, err)
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select array(select group_id from account_groups where account_id=$1 order by group_id) = ARRAY[$2::bigint]`, id, group.ID).Scan(&keptOriginalGroup))
	require.True(t, keptOriginalGroup)
	// Multi-group binding is preserved across keyless and keyed syncs.
	_, err = integrationDB.ExecContext(ctx, `insert into account_groups(account_id,group_id)values($1,$2) on conflict do nothing`, id, other.ID)
	require.NoError(t, err)
	_, err = r.ApplyToolGatewaySync(ctx, &rotOtherGroup, enc)
	require.NoError(t, err)
	var multiCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select count(*) from account_groups where account_id=$1`, id).Scan(&multiCount))
	require.Equal(t, 2, multiCount)
	_, err = integrationDB.ExecContext(ctx, `delete from account_groups where account_id=$1 and group_id=$2`, id, other.ID)
	require.NoError(t, err)
	// Actual-group RC-05 check on real PostgreSQL: non_residential_test cell created in prod
	// group is blocked, then unblocks after admin moves it to a non-prod test group even when
	// sync batch still uses prod TargetGroupID.
	nonProdGroup := mustCreateGroup(t, integrationEntClient, &service.Group{Name: "tg-staging-test-" + uuid.NewString()[:8], Description: "non-prod", RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, nonProdGroup.ID)
	nonResFlag := true
	loginAuth := "login"
	nonResBatch := batch
	nonResBatch.Cells = []service.ToolGatewaySyncCellInput{{
		CellID: "c-nonres", Name: "nonres", APIKey: "fixture-nonres",
		AuthMode: &loginAuth, NonResidentialTest: &nonResFlag, Schedulable: &ready,
	}}
	nonResRes, err := r.ApplyToolGatewaySync(ctx, &nonResBatch, enc)
	require.NoError(t, err)
	nonResID := nonResRes.Items[0].AccountID
	var nonResBlocked bool
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select coalesce((extra->>'non_residential_test_blocked')::boolean,false) from accounts where id=$1`, nonResID).Scan(&nonResBlocked))
	require.True(t, nonResBlocked)
	_, err = integrationDB.ExecContext(ctx, `delete from account_groups where account_id=$1`, nonResID)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, `insert into account_groups(account_id,group_id)values($1,$2)`, nonResID, nonProdGroup.ID)
	require.NoError(t, err)
	nonResStatus := batch
	nonResStatus.SnapshotOnly = true
	nonResStatus.Cells = []service.ToolGatewaySyncCellInput{{
		CellID: "c-nonres", AuthMode: &loginAuth, NonResidentialTest: &nonResFlag, NodeSchedulable: &ready,
	}}
	_, err = r.ApplyToolGatewaySync(ctx, &nonResStatus, nil)
	require.NoError(t, err)
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select coalesce((extra->>'non_residential_test_blocked')::boolean,false) from accounts where id=$1`, nonResID).Scan(&nonResBlocked))
	require.False(t, nonResBlocked)
	alias := batch
	alias.NodeID += "-other"
	_, err = r.ApplyToolGatewaySync(ctx, &alias, enc)
	require.Error(t, err)
	collision := batch
	collision.IngressBaseURL = "https://another.example"
	_, err = r.ApplyToolGatewaySync(ctx, &collision, enc)
	require.Error(t, err)
	missing := status
	missing.Cells = []service.ToolGatewaySyncCellInput{{CellID: "absent", Schedulable: &off}}
	ack, err := r.ApplyToolGatewaySync(ctx, &missing, nil)
	require.NoError(t, err)
	require.Equal(t, "skipped_unregistered", ack.Items[0].Action)
	// A different node importing the same origin/Cell concurrently must not
	// leave a second account. The group lock and durable indexes arbitrate.
	aliasRace := batch
	aliasRace.Cells = []service.ToolGatewaySyncCellInput{{CellID: "alias", Name: "alias", APIKey: "test-alias"}}
	aliasOther := aliasRace
	aliasOther.NodeID += "-alias"
	aliasOther.IngressBaseURL += ":443"
	race := make(chan error, 2)
	var barrier = make(chan struct{})
	for _, b := range []service.ToolGatewaySyncInput{aliasRace, aliasOther} {
		go func() { <-barrier; _, e := r.ApplyToolGatewaySync(ctx, &b, enc); race <- e }()
	}
	close(barrier)
	e1, e2 := <-race, <-race
	require.True(t, (e1 == nil) != (e2 == nil))
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select count(*) from accounts where tool_gateway_sync_origin(credentials->>'base_url')=tool_gateway_sync_origin($1) and extra->>'cell_id'='alias'`, url).Scan(&count))
	require.Equal(t, 1, count)
	// A status notification cannot adopt a legacy manual account. Explicit
	// registration seals the old key while preserving that key's target digest.
	legacyKey := "fixture-manual"
	legacy := mustCreateAccount(t, integrationEntClient, &service.Account{Name: uuid.NewString(), Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey, Extra: map[string]any{"tool_gateway_mode": true, "cell_id": "legacy"}, Credentials: map[string]any{"base_url": url, "api_key": legacyKey}})
	cleanup.accountIDs = append(cleanup.accountIDs, legacy.ID)
	legacyBundle := batch
	legacyBundle.Cells = []service.ToolGatewaySyncCellInput{{CellID: "legacy", Schedulable: &off}}
	lr, e := r.ApplyToolGatewaySync(ctx, &legacyBundle, nil)
	require.NoError(t, e)
	require.Equal(t, 1, lr.Skipped)
	legacyBundle.Cells[0].APIKey = legacyKey
	legacyBundle.Cells[0].Name = "legacy"
	lr, e = r.ApplyToolGatewaySync(ctx, &legacyBundle, enc)
	require.NoError(t, e)
	require.Equal(t, legacy.ID, lr.Items[0].AccountID)
	var sealedOK bool
	require.NoError(t, integrationDB.QueryRowContext(ctx, `select not (credentials ? 'api_key') and credentials ? 'cell_key_ciphertext' and encode(tool_gateway_target_digest(credentials,extra),'hex')=$2 from accounts where id=$1`, legacy.ID, service.CellTargetDigest(url, "legacy", legacyKey)).Scan(&sealedOK))
	require.True(t, sealedOK)
	ordinary := mustCreateAccount(t, integrationEntClient, &service.Account{Name: uuid.NewString(), Platform: service.PlatformAnthropic, Type: service.AccountTypeAPIKey, Status: "disabled"})
	cleanup.accountIDs = append(cleanup.accountIDs, ordinary.ID)
	_, err = integrationDB.ExecContext(ctx, `insert into account_groups(account_id,group_id)values($1,$2)`, ordinary.ID, other.ID)
	require.NoError(t, err)
	_, err = r.ApplyToolGatewaySync(context.Background(), &otherGroupSync, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "MIXED_GROUP")

}

func TestCellLegacyNodePauseMigrationIsIdempotent(t *testing.T) {
	ctx := t.Context()
	tx, err := integrationDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `CREATE TEMP TABLE accounts (
		id integer PRIMARY KEY, extra jsonb, schedulable boolean,
		auto_pause_on_expired boolean, expires_at timestamptz
	);
	INSERT INTO accounts VALUES
		(1, '{"tool_gateway_mode":true,"sync_reason":"gateway_unready"}',false,false,now()-interval '1 day'),
		(2, '{"tool_gateway_mode":true,"sync_reason":"gateway_unready"}',false,true,now()-interval '1 day'),
		(3, '{"tool_gateway_mode":true,"node_schedulable":false,"sync_reason":"gateway_unready"}',false,false,NULL),
		(4, '{"tool_gateway_mode":true}',false,false,NULL),
		(5, '{"sync_reason":"gateway_unready"}',false,false,NULL),
		(6, '{"tool_gateway_mode":true,"sync_reason":"ready"}',false,false,NULL)`)
	require.NoError(t, err)
	migration, err := migrations.FS.ReadFile("259_cell_node_schedulable.sql")
	require.NoError(t, err)
	for _, want := range []int64{1, 0} {
		result, err := tx.ExecContext(ctx, string(migration))
		require.NoError(t, err)
		affected, err := result.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, want, affected)
	}
	var changed bool
	require.NoError(t, tx.QueryRowContext(ctx, `SELECT schedulable AND extra->'node_schedulable'='false'::jsonb FROM accounts WHERE id=1`).Scan(&changed))
	require.True(t, changed)
	var schedulable, hasNodeBit bool
	require.NoError(t, tx.QueryRowContext(ctx, `SELECT schedulable,extra ? 'node_schedulable' FROM accounts WHERE id=6`).Scan(&schedulable, &hasNodeBit))
	require.False(t, schedulable)
	require.False(t, hasNodeBit)
}

func TestToolGatewaySyncMaxMainSessionsPostgres(t *testing.T) {
	ctx := t.Context()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)
	group := mustCreateGroup(t, integrationEntClient, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	repo := newAccountRepositoryWithSQL(integrationEntClient, integrationDB, nil)
	enc, err := NewAESEncryptor(&config.Config{Totp: config.TotpConfig{EncryptionKey: strings.Repeat("42", 32)}})
	require.NoError(t, err)
	node := uuid.NewString()
	batch := service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: "https://" + node + ".example", TargetGroupID: group.ID}
	for _, step := range []struct {
		name, key, storedLimit  string
		snapshotOnly            bool
		inConcur, scopes, limit int
		wantConcur              int
	}{
		{"create", "fixture", "2", false, 8, 12, 2, 2},
		{"full update", "fixture", "3", false, 8, 12, 3, 3},
		{"full clear", "fixture", "", false, 8, 12, 0, 12},
		{"capacity update", "", "4", false, 9, 12, 4, 4},
		{"status preserves limit", "", "4", false, 0, 0, 0, 4},
		{"limit-only update", "", "5", false, 9, 0, 5, 5},
		{"capacity clears limit", "", "", false, 9, 12, 0, 12},
		{"snapshot sets limit", "", "2", true, 8, 12, 2, 2},
		{"snapshot capacity clears limit", "", "", true, 3, 12, 0, 12},
	} {
		t.Run(step.name, func(t *testing.T) {
			batch.SnapshotOnly = step.snapshotOnly
			batch.Cells = []service.ToolGatewaySyncCellInput{{CellID: "cell", Name: "cell", APIKey: step.key, Concurrency: step.inConcur, MaxScopes: step.scopes, MaxMainSessions: step.limit}}
			result, err := repo.ApplyToolGatewaySync(ctx, &batch, enc)
			require.NoError(t, err)
			var storedLimit, storedScopes string
			var storedConcur int
			require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT COALESCE(extra->>'max_main_sessions',''), extra->>'max_scopes', concurrency FROM accounts WHERE id=$1`, result.Items[0].AccountID).Scan(&storedLimit, &storedScopes, &storedConcur))
			require.Equal(t, step.storedLimit, storedLimit)
			require.Equal(t, "12", storedScopes)
			require.Equal(t, step.wantConcur, storedConcur)
		})
	}
}

func TestToolGatewaySyncKeylessSnapshotAndDecommissionPostgres(t *testing.T) {
	ctx := t.Context()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)
	group := mustCreateGroup(t, integrationEntClient, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	repo := newAccountRepositoryWithSQL(integrationEntClient, integrationDB, nil)
	enc, err := NewAESEncryptor(&config.Config{Totp: config.TotpConfig{EncryptionKey: strings.Repeat("42", 32)}})
	require.NoError(t, err)
	node := uuid.NewString()
	batch := service.ToolGatewaySyncInput{NodeID: node, IngressBaseURL: "https://" + node + ".example", TargetGroupID: group.ID,
		ControlBaseURL: "https://control.example", NodeControlToken: "fixture-control-token",
		Cells: []service.ToolGatewaySyncCellInput{{CellID: "cell", Name: "cell", APIKey: "fixture", Revision: 10,
			AccountBindingGeneration: 3, IdentityState: new("ready"), Concurrency: 2, MaxScopes: 4, MaxMainSessions: 1}}}
	result, err := repo.ApplyToolGatewaySync(ctx, &batch, enc)
	require.NoError(t, err)
	id := result.Items[0].AccountID
	batch.SnapshotOnly, batch.ControlBaseURL, batch.NodeControlToken = true, "", ""
	batch.Cells[0] = service.ToolGatewaySyncCellInput{CellID: "cell", Revision: 11, Concurrency: 5, MaxScopes: 8, MaxMainSessions: 3}
	_, err = repo.ApplyToolGatewaySync(ctx, &batch, nil)
	require.NoError(t, err)
	var concurrency, scopes, sessions int
	var controlURL, controlToken string
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT concurrency,extra->>'max_scopes',extra->>'max_main_sessions',credentials->>'control_base_url',credentials->>'node_control_token' FROM accounts WHERE id=$1`, id).
		Scan(&concurrency, &scopes, &sessions, &controlURL, &controlToken))
	require.Equal(t, []int{3, 8, 3}, []int{concurrency, scopes, sessions})
	require.Equal(t, "https://control.example", controlURL)
	require.Equal(t, "fixture-control-token", controlToken)

	batch.SnapshotOnly = false
	batch.Cells[0] = service.ToolGatewaySyncCellInput{CellID: "cell", Schedulable: new(false), Reason: "decommissioned", IdentityState: new("signed_out")}
	result, err = repo.ApplyToolGatewaySync(ctx, &batch, nil)
	require.NoError(t, err)
	require.False(t, result.Items[0].Stale)
	require.False(t, result.Items[0].Schedulable)
	var adminEnabled, nodeEnabled, hasControl bool
	var reason, identity string
	var generation, revision, postDecommConcur int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT concurrency,schedulable,extra->>'node_schedulable',extra->>'node_reason',extra->>'account_binding_generation',extra->>'identity_state',extra->>'revision',credentials ?| ARRAY['control_base_url','node_control_token'] FROM accounts WHERE id=$1`, id).
		Scan(&postDecommConcur, &adminEnabled, &nodeEnabled, &reason, &generation, &identity, &revision, &hasControl))
	require.Equal(t, 3, postDecommConcur)
	require.True(t, adminEnabled)
	require.False(t, nodeEnabled)
	require.Equal(t, "decommissioned", reason)
	require.Equal(t, 3, generation)
	require.Equal(t, "ready", identity)
	require.Equal(t, 11, revision)
	require.False(t, hasControl)
}

func TestCellDrainingOnlyAllowsExistingRunContinuation(t *testing.T) {
	l := newCellRoutingLab(t)
	ctx := t.Context()
	session := uuid.NewString()
	l.up.mode.Store(1)
	first, err := l.route(ctx, session, false)
	require.NoError(t, err)
	first.Selection.ReleaseFunc()
	_, err = integrationDB.ExecContext(ctx, `UPDATE accounts SET extra=extra||'{"node_schedulable":false,"sync_reason":"draining_inflight"}'::jsonb WHERE id IN ($1,$2)`, l.ids[0], l.ids[1])
	require.NoError(t, err)
	_, err = l.route(ctx, uuid.NewString(), false)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	_, err = l.routeBody(ctx, session, `{"tools":[{"name":"Read","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"new turn"}]}`)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	_, err = l.route(ctx, session, false)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
	l.up.mode.Store(0)
	next, err := l.route(ctx, session, true)
	require.NoError(t, err)
	require.Equal(t, first.Selection.Account.ID, next.Selection.Account.ID)
	next.Selection.ReleaseFunc()
	_, err = l.route(ctx, session, true)
	require.ErrorIs(t, err, service.ErrCellUnavailable)
}

// Pass a real Node Admin export to this test for cross-checkout interop. CI
// without the other checkout still exercises the HTTP contract with a fixture.
func TestToolGatewaySyncHTTPImportPostgres(t *testing.T) {
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)
	g := mustCreateGroup(t, integrationEntClient, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, g.ID)
	cfg := &config.Config{Totp: config.TotpConfig{EncryptionKeyConfigured: true, EncryptionKey: strings.Repeat("34", 32)}}
	repo := NewAdminAccountRepository(integrationEntClient, integrationDB, nil)
	groups := NewAdminGroupRepository(integrationEntClient, integrationDB)
	cellGw := service.ProvideCellGateway(cfg, NewCellLedgerAdapter(integrationEntClient, integrationDB, integrationRedis, nil), nil)
	svc := service.ProvideAdminService(cfg, nil, groups, repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, integrationEntClient, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, cellGw, nil, nil)
	h := adminhandler.NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	var body = map[string]any{"schema_version": 1, "node_id": uuid.NewString(), "ingress_base_url": "https://interop.example", "cells": []map[string]any{{"cell_id": "fixture", "api_key": "fixture-import", "schedulable": false}}}
	if p := os.Getenv("S307_TEST_EXPORT"); p != "" {
		raw, err := os.ReadFile(p)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &body))
	}
	body["target_group_id"] = g.ID
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/api/v1/admin/tool-gateway/cells/sync", bytes.NewReader(raw))
		h.SyncToolGatewayCells(c)
		require.Equal(t, 200, w.Code)
		var reply struct {
			Code int
			Data service.ToolGatewaySyncResult
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
		require.Zero(t, reply.Code)
		require.Equal(t, body["node_id"], reply.Data.NodeID)
		for _, it := range reply.Data.Items {
			require.Len(t, it.KeySHA256, 64)
		}
		if i == 0 {
			require.Positive(t, reply.Data.Created)
		} else {
			require.Zero(t, reply.Data.Created)
			require.Positive(t, reply.Data.Updated)
		}
	}
}

func TestToolGatewaySyncTierAndNonOverwritingNotePostgres(t *testing.T) {
	ctx := t.Context()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)

	g := mustCreateGroup(t, integrationEntClient, &service.Group{Name: uuid.NewString(), RateMultiplier: 1})
	cleanup.groupIDs = append(cleanup.groupIDs, g.ID)

	cfg := &config.Config{Totp: config.TotpConfig{EncryptionKeyConfigured: true, EncryptionKey: strings.Repeat("34", 32)}}
	repo := NewAdminAccountRepository(integrationEntClient, integrationDB, nil)
	groups := NewAdminGroupRepository(integrationEntClient, integrationDB)
	cellGw := service.ProvideCellGateway(cfg, NewCellLedgerAdapter(integrationEntClient, integrationDB, integrationRedis, nil), nil)
	svc := service.ProvideAdminService(cfg, nil, groups, repo, nil, nil, nil, nil, nil, nil, nil, nil, nil, integrationEntClient, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, cellGw, nil, nil)
	h := adminhandler.NewAccountHandler(svc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	nodeID := "node-" + uuid.NewString()[:8]
	origin := "https://" + nodeID + ".example"
	postSync := func(payload map[string]any) service.ToolGatewaySyncResult {
		t.Helper()
		raw, err := json.Marshal(payload)
		require.NoError(t, err)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/api/v1/admin/tool-gateway/cells/sync", bytes.NewReader(raw))
		h.SyncToolGatewayCells(c)
		require.Equal(t, 200, w.Code, w.Body.String())
		var reply struct {
			Code int
			Data service.ToolGatewaySyncResult
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
		require.Zero(t, reply.Code)
		return reply.Data
	}

	// 1. Brand-new create (matches == 0) with subscription_tier=max_20x and note -> initializes accounts.notes AND extra.cell_note
	res1 := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": origin,
		"target_group_id":  g.ID,
		"cells": []map[string]any{{
			"cell_id":                    "cell-01",
			"name":                       nodeID + "/cell-01",
			"api_key":                    "fixture-tier-key-1",
			"concurrency":                4,
			"max_scopes":                 16,
			"max_main_sessions":          4,
			"account_binding_generation": 1,
			"revision":                   1,
			"auth_mode":                  "login",
			"subscription_type":          "max",
			"subscription_tier":          "max_20x",
			"note":                       "初始节点备注\r\n批次1",
			"schedulable":                true,
			"node_schedulable":           true,
		}},
	})
	require.Equal(t, 1, res1.Created)
	accID := res1.Items[0].AccountID
	cleanup.accountIDs = append(cleanup.accountIDs, accID)

	acc, err := repo.GetByID(ctx, accID)
	require.NoError(t, err)
	require.NotNil(t, acc.Notes)
	require.Equal(t, "初始节点备注 批次1", *acc.Notes)
	require.Equal(t, "初始节点备注 批次1", acc.CellNote())
	require.Equal(t, "max_20x", acc.CellDetectedSubscriptionTier())
	require.Equal(t, "max_20x", acc.CellEffectiveSubscriptionTier())

	// 2. Admin manually edits accounts.notes AND sets admin_subscription_tier=max_5x via UpdateAccount
	manualNote := "商务手工备注"
	updatedAcc, err := svc.UpdateAccount(ctx, accID, &service.UpdateAccountInput{
		Name:  nodeID + "/cell-01-renamed",
		Notes: &manualNote,
		Extra: map[string]any{
			"tool_gateway_mode":       true,
			"cell_id":                 "cell-01",
			"admin_subscription_tier": "max_5x",
		},
	})
	require.NoError(t, err)
	require.NotNil(t, updatedAcc.Notes)
	require.Equal(t, "商务手工备注", *updatedAcc.Notes)
	require.Equal(t, "初始节点备注 批次1", updatedAcc.CellNote(), "UpdateAccount must not wipe managed cell_note")
	require.Equal(t, "max_20x", updatedAcc.CellDetectedSubscriptionTier(), "UpdateAccount must not wipe managed subscription_tier")
	require.Equal(t, "max_5x", updatedAcc.CellAdminSubscriptionTier())
	require.Equal(t, "max_5x", updatedAcc.CellEffectiveSubscriptionTier())

	// 3. Second sync with new note -> updates extra.cell_note, NEVER overwrites accounts.notes (OQ-3)
	res2 := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": origin,
		"target_group_id":  g.ID,
		"snapshot_only":    true,
		"cells": []map[string]any{{
			"cell_id":                    "cell-01",
			"account_binding_generation": 1,
			"revision":                   2,
			"note":                       "节点改名备注",
		}},
	})
	require.Equal(t, 1, res2.Updated)
	acc, err = repo.GetByID(ctx, accID)
	require.NoError(t, err)
	require.NotNil(t, acc.Notes)
	require.Equal(t, "商务手工备注", *acc.Notes, "existing accounts.notes must NEVER be overwritten by sync")
	require.Equal(t, "节点改名备注", acc.CellNote())
	require.Equal(t, "max_5x", acc.CellEffectiveSubscriptionTier(), "admin_subscription_tier override must survive sync")

	// 4. SnapshotOnly sync omitting note (nil) -> preserves extra.cell_note and accounts.notes
	postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": origin,
		"target_group_id":  g.ID,
		"snapshot_only":    true,
		"cells": []map[string]any{{
			"cell_id":                    "cell-01",
			"account_binding_generation": 1,
			"revision":                   3,
			"node_schedulable":           true,
		}},
	})
	acc, err = repo.GetByID(ctx, accID)
	require.NoError(t, err)
	require.Equal(t, "节点改名备注", acc.CellNote(), "omitted note (nil) must preserve extra.cell_note")
	require.Equal(t, "商务手工备注", *acc.Notes)

	// 5. Explicit note="" & AccountBindingGeneration advance without new tier -> removes cell_note & stale subscription_tier, keeps accounts.notes
	postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": origin,
		"target_group_id":  g.ID,
		"snapshot_only":    true,
		"cells": []map[string]any{{
			"cell_id":                    "cell-01",
			"account_binding_generation": 2,
			"revision":                   4,
			"subscription_type":          "pro",
			"note":                       "",
		}},
	})
	acc, err = repo.GetByID(ctx, accID)
	require.NoError(t, err)
	require.Empty(t, acc.CellNote(), "explicit empty note must delete extra.cell_note")
	_, hasTier := acc.Extra["subscription_tier"]
	require.False(t, hasTier, "advancing account_binding_generation without new tier must clear stale subscription_tier")
	require.Equal(t, "商务手工备注", *acc.Notes, "clearing cell_note must never touch accounts.notes")
}

// TestPLRT01_ConcurrentSyncAndUsageLogsBatchInsertNoDeadlock verifies on real
// PostgreSQL that concurrent ApplyToolGatewaySync (including login cells with
// subject_hash reconciliation) racing against concurrent usage_logs batch inserts
// on the same groups and accounts completes with zero unhandled 40P01 errors and
// exact 1:1 usage_logs persistence.
func TestPLRT01_ConcurrentSyncAndUsageLogsBatchInsertNoDeadlock(t *testing.T) {
	ctx := t.Context()
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)

	group := mustCreateGroup(t, integrationEntClient, &service.Group{
		Name:           "plr-t01-dl-group-" + uuid.NewString()[:8],
		Platform:       service.PlatformAnthropic,
		RateMultiplier: 1,
	})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	user := mustCreateUser(t, integrationEntClient, &service.User{Balance: 100})
	cleanup.userIDs = append(cleanup.userIDs, user.ID)
	apiKey := mustCreateApiKey(t, integrationEntClient, &service.APIKey{
		UserID:  user.ID,
		GroupID: &group.ID,
		Key:     "sk-plr-t01-" + uuid.NewString(),
		Name:    "plr-t01-key",
	})
	cleanup.apiKeyIDs = append(cleanup.apiKeyIDs, apiKey.ID)

	enc, err := NewAESEncryptor(&config.Config{
		Totp: config.TotpConfig{
			EncryptionKey:           strings.Repeat("42", 32),
			EncryptionKeyConfigured: true,
		},
	})
	require.NoError(t, err)

	accountRepo := newAccountRepositoryWithSQL(integrationEntClient, integrationDB, nil)
	usageLogRepo := NewUsageLogRepository(integrationEntClient, integrationDB)

	nodeID := "plr-t01-node-" + uuid.NewString()[:8]
	origin := "https://" + nodeID + ".example"
	authLogin := "login"
	ready := true
	hash1 := fmt.Sprintf("%064x", time.Now().UnixNano())
	hash2 := fmt.Sprintf("%064x", time.Now().UnixNano()+7)

	regRes, err := accountRepo.ApplyToolGatewaySync(ctx, &service.ToolGatewaySyncInput{
		SchemaVersion:  1,
		NodeID:         nodeID,
		IngressBaseURL: origin,
		TargetGroupID:  group.ID,
		Cells: []service.ToolGatewaySyncCellInput{
			{
				CellID:                   "cell-01",
				Name:                     "plr-cell-01",
				APIKey:                   "agw_plr_key_1",
				AccountBindingGeneration: 1,
				Revision:                 1,
				AuthMode:                 &authLogin,
				NodeSchedulable:          &ready,
				SubjectHash:              &hash1,
			},
			{
				CellID:                   "cell-02",
				Name:                     "plr-cell-02",
				APIKey:                   "agw_plr_key_2",
				AccountBindingGeneration: 1,
				Revision:                 1,
				AuthMode:                 &authLogin,
				NodeSchedulable:          &ready,
				SubjectHash:              &hash2,
			},
		},
	}, enc)
	require.NoError(t, err)
	require.Len(t, regRes.Items, 2)
	accIDs := []int64{regRes.Items[0].AccountID, regRes.Items[1].AccountID}
	cleanup.accountIDs = append(cleanup.accountIDs, accIDs...)

	const (
		syncWorkers       = 6
		syncRounds        = 25
		usageWorkers      = 8
		usageRounds       = 25
		expectedUsageRows = usageWorkers * usageRounds
	)
	reqPrefix := "plr-t01-ul-" + uuid.NewString()[:8]
	t.Cleanup(func() {
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM usage_logs WHERE request_id LIKE $1`, reqPrefix+"%")
	})

	start := make(chan struct{})
	errCh := make(chan error, syncWorkers*syncRounds+usageWorkers*usageRounds)
	var wg sync.WaitGroup

	// Concurrent ApplyToolGatewaySync workers (locking groups -> accounts -> subject_hash reconcile)
	for w := 0; w < syncWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start
			for r := 0; r < syncRounds; r++ {
				rev := int64(10 + r*syncWorkers + workerID)
				_, sErr := accountRepo.ApplyToolGatewaySync(ctx, &service.ToolGatewaySyncInput{
					SchemaVersion:  1,
					NodeID:         nodeID,
					IngressBaseURL: origin,
					TargetGroupID:  group.ID,
					SnapshotOnly:   true,
					Cells: []service.ToolGatewaySyncCellInput{
						{
							CellID:                   "cell-01",
							AccountBindingGeneration: 1,
							Revision:                 rev,
							AuthMode:                 &authLogin,
							NodeSchedulable:          &ready,
							SubjectHash:              &hash1,
						},
						{
							CellID:                   "cell-02",
							AccountBindingGeneration: 1,
							Revision:                 rev,
							AuthMode:                 &authLogin,
							NodeSchedulable:          &ready,
							SubjectHash:              &hash2,
						},
					},
				}, nil)
				if sErr != nil {
					errCh <- fmt.Errorf("sync worker %d round %d: %w", workerID, r, sErr)
				}
			}
		}(w)
	}

	// Concurrent usage_logs batch inserts (checking FK FOR KEY SHARE on accounts -> groups)
	for w := 0; w < usageWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			<-start
			for r := 0; r < usageRounds; r++ {
				gid := group.ID
				accID := accIDs[(workerID+r)%len(accIDs)]
				_, uErr := usageLogRepo.Create(ctx, &service.UsageLog{
					UserID:       user.ID,
					APIKeyID:     apiKey.ID,
					AccountID:    accID,
					GroupID:      &gid,
					RequestID:    fmt.Sprintf("%s-w%d-r%d", reqPrefix, workerID, r),
					Model:        "claude-haiku-5-5",
					InputTokens:  100,
					OutputTokens: 20,
					BillingType:  service.BillingTypeBalance,
					RequestType:  service.RequestTypeSync,
					CreatedAt:    time.Now().UTC(),
				})
				if uErr != nil {
					errCh <- fmt.Errorf("usage_logs worker %d round %d: %w", workerID, r, uErr)
				}
			}
		}(w)
	}

	close(start)
	wg.Wait()
	close(errCh)

	var errs []error
	for e := range errCh {
		errs = append(errs, e)
	}
	require.Empty(t, errs, "expected zero unhandled errors (including 40P01) under concurrent sync + usage_logs inserts")

	var persisted int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM usage_logs WHERE request_id LIKE $1`, reqPrefix+"%").Scan(&persisted))
	require.Equal(t, expectedUsageRows, persisted, "usage_logs persistence must be 1:1 exact")
}

type plrT01PGStreamFlushRecorder struct {
	mu         sync.Mutex
	header     http.Header
	statusCode int
	buf        bytes.Buffer
	firstFlush chan struct{}
	flushOnce  sync.Once
}

func (r *plrT01PGStreamFlushRecorder) Header() http.Header { return r.header }
func (r *plrT01PGStreamFlushRecorder) WriteHeader(code int) {
	r.mu.Lock()
	if r.statusCode == 0 {
		r.statusCode = code
	}
	r.mu.Unlock()
}
func (r *plrT01PGStreamFlushRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}
func (r *plrT01PGStreamFlushRecorder) Flush() {
	r.flushOnce.Do(func() { close(r.firstFlush) })
}

type plrT01PGStallingUpstream struct {
	service.HTTPUpstream
	reply func(*http.Request) (*http.Response, error)
}

func (u *plrT01PGStallingUpstream) Do(r *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	return u.reply(r)
}

// TestPLRT01_FirstHopDisconnectAnchorSettlesOnceViaCellsSyncPostgres verifies
// end-to-end on real PostgreSQL + Redis that a first-hop stateful bound
// ToolGateway Cell session whose client disconnects and hits the >90s drain
// timeout without : agw-billable-usage:
//  1. Emits ZERO live BillingSourceSSEFallback balance debit;
//  2. Persists a 0-token, $0 attribution anchor row in usage_logs carrying
//     (session_id, user_id, api_key_id, group_id, account_id) and advances
//     tool_gateway_run_holds to terminal_seen=true;
//  3. Settles EXACTLY ONCE at 1x (not 5x) when the Cell's carryover receipt
//     with 5x30K call_tiers arrives via POST /api/v1/admin/tool-gateway/cells/sync,
//     resolved via real PostgreSQL ResolveCarryoverAttribution;
//  4. Deduplicates idempotently on replay with zero extra debit.
func TestPLRT01_FirstHopDisconnectAnchorSettlesOnceViaCellsSyncPostgres(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := t.Context()
	cl := testEntClient(t)
	cleanup := &toolGatewayFixtureCleanup{}
	registerToolGatewayCleanup(t, cleanup)

	group := mustCreateGroup(t, cl, &service.Group{
		Name:                      "plr-t01-1hop-group-" + uuid.NewString()[:8],
		Platform:                  service.PlatformAnthropic,
		RateMultiplier:            1.0,
		LongContextPricingEnabled: true,
	})
	cleanup.groupIDs = append(cleanup.groupIDs, group.ID)
	user := mustCreateUser(t, cl, &service.User{Balance: 10.0})
	cleanup.userIDs = append(cleanup.userIDs, user.ID)
	key := mustCreateApiKey(t, cl, &service.APIKey{
		UserID:  user.ID,
		GroupID: &group.ID,
		Key:     "sk-plr01-1hop-" + uuid.NewString(),
		Name:    "plr-t01-1hop-key",
	})
	cleanup.apiKeyIDs = append(cleanup.apiKeyIDs, key.ID)
	key.Group = group
	key.User = user

	cfg := &config.Config{
		Totp: config.TotpConfig{
			EncryptionKeyConfigured: true,
			EncryptionKey:           strings.Repeat("61", 32),
		},
	}
	pricing := service.NewPricingService(cfg, nil)
	require.NoError(t, pricing.Initialize())
	billing := service.NewBillingService(cfg, pricing)
	resolver := service.NewModelPricingResolver(nil, billing)

	accounts := NewAccountRepository(cl, integrationDB, nil)
	adminAccounts := NewAdminAccountRepository(cl, integrationDB, nil)
	adminGroups := NewAdminGroupRepository(cl, integrationDB)
	groups := NewGroupRepository(cl, integrationDB)
	users := NewUserRepository(cl, integrationDB)
	usageLogs := NewUsageLogRepository(cl, integrationDB)
	usageBilling := NewUsageBillingRepository(cl, integrationDB)
	ledger := NewCellLedgerAdapter(cl, integrationDB, integrationRedis, nil)
	cellGw := cellgateway.NewGateway(cfg, ledger, nil)
	cellGw.SetDisconnectDrainAfterFuncForTest(func(_ time.Duration, onTimeout func()) func() {
		go onTimeout()
		return func() {}
	})

	adminSvc := service.ProvideAdminService(
		cfg, nil, adminGroups, adminAccounts, nil, nil, nil, nil, nil, nil, nil, nil, nil,
		cl, nil, nil, nil, nil, nil, nil, nil, nil, nil, billing, nil, nil, nil,
		cellGw, usageBilling, usageLogs,
	)
	adminH := adminhandler.NewAccountHandler(adminSvc, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)

	nodeID := "plr01-1hop-node-" + uuid.NewString()[:8]
	origin := "https://" + nodeID + ".example:8443"
	postSync := func(payload map[string]any) service.ToolGatewaySyncResult {
		raw, err := json.Marshal(payload)
		require.NoError(t, err)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/tool-gateway/cells/sync", bytes.NewReader(raw))
		c.Request.Header.Set("Content-Type", "application/json")
		adminH.SyncToolGatewayCells(c)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var reply struct {
			Code int
			Data service.ToolGatewaySyncResult
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &reply))
		require.Zero(t, reply.Code)
		return reply.Data
	}

	// 1. Register and admit cell-01 on real PostgreSQL.
	reg := postSync(map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": origin,
		"target_group_id":  group.ID,
		"cells": []map[string]any{{
			"cell_id":           "cell-01",
			"name":              "plr01-1hop-cell",
			"api_key":           "plr01-1hop-secret",
			"concurrency":       2,
			"max_scopes":        4,
			"max_main_sessions": 2,
			"schedulable":       true,
		}},
	})
	require.Equal(t, 1, reg.Created)
	accountID := reg.Items[0].AccountID
	cleanup.accountIDs = append(cleanup.accountIDs, accountID)
	admitFixtureCell(t, accountID)

	// 2. Wire real GatewayService + GatewayHandler sharing the same PG ledger & cellGw.
	slots := service.NewConcurrencyService(NewConcurrencyCache(integrationRedis, 15, 30))
	bc := service.NewBillingCacheService(NewBillingCache(integrationRedis), users, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(bc.Stop)

	upstream := &plrT01PGStallingUpstream{
		reply: func(r *http.Request) (*http.Response, error) {
			pr, pw := io.Pipe()
			go func() {
				defer pw.Close()
				_, _ = io.WriteString(pw, "event: message_start\n"+
					`data: {"type":"message_start","message":{"id":"msg_1hop_stall","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[],"usage":{"input_tokens":15000,"output_tokens":1}}}`+"\n\n")
				<-r.Context().Done()
				_ = pw.CloseWithError(r.Context().Err())
			}()
			h := http.Header{
				"Content-Type":                   {"text/event-stream"},
				cellgateway.SegmentOutcomeHeader: {"accepted"},
				"X-Request-Id":                   {"req-plr01-1hop-" + uuid.NewString()[:8]},
			}
			return &http.Response{StatusCode: http.StatusOK, Header: h, Body: pr}, nil
		},
	}

	gwSvc := service.NewGatewayService(
		accounts, groups, usageLogs, usageBilling, users, nil, nil, nil,
		cfg, nil, slots, billing, nil, bc, nil, upstream, &service.DeferredService{},
		nil, nil, nil, nil, nil, nil, nil, resolver, nil, nil, nil,
	)
	gwSvc.SetCellLedger(ledger)
	gwSvc.SetCellGateway(cellGw)
	gwH := handler.NewGatewayHandler(gwSvc, nil, nil, nil, nil, slots, bc, nil, nil, nil, nil, nil, nil, cfg, nil)
	gwH.SetCellGateway(cellGw)

	// 3. Execute first-hop POST /v1/messages that disconnects and hits >90s drain timeout.
	sessionID := "sess-plr01-pg-1hop-" + uuid.NewString()
	sessDigest := sha256.Sum256([]byte(sessionID))
	carryID := "agw-carry:cell-01:plr01-1hop:" + uuid.NewString()
	t.Cleanup(func() {
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM usage_billing_dedup WHERE request_id = $1`, carryID)
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM usage_logs WHERE session_id = $1`, sessionID)
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_run_holds WHERE account_id = $1 AND session_digest = $2`, accountID, sessDigest[:])
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_bindings WHERE group_id = $1 AND session_id = $2`, group.ID, sessionID)
		_, _ = integrationDB.ExecContext(context.Background(), `DELETE FROM tool_gateway_session_owners WHERE session_digest = $1`, sessDigest[:])
	})

	reqCtx, cancelReq := context.WithCancel(context.Background())
	defer cancelReq()
	rec := &plrT01PGStreamFlushRecorder{
		header:     make(http.Header),
		firstFlush: make(chan struct{}),
	}
	go func() {
		<-rec.firstFlush
		cancelReq()
	}()

	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(
		`{"model":"claude-haiku-5-5","stream":true,"max_tokens":128,"tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"first hop long tool task"}]}`,
	)).WithContext(reqCtx)
	c.Request.Header = http.Header{
		"Content-Type":                      {"application/json"},
		cellgateway.ClaudeCodeSessionHeader: {sessionID},
		"Anthropic-Version":                 {"2023-06-01"},
	}
	c.Set(string(middleware.ContextKeyAPIKey), key)
	c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: user.ID, Concurrency: 2})

	gwH.Messages(c)

	// Assert: 0 live balance charge, 0 usage_billing_dedup rows, hold terminal_seen=true,
	// and exactly 1 zero-token $0 attribution anchor row in usage_logs.
	var balance float64
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 10.0, balance, 1e-12, "first-hop disconnect drain timeout must NOT deduct live balance")

	var dedupCount int
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM usage_billing_dedup WHERE api_key_id = $1`, key.ID).Scan(&dedupCount))
	require.Zero(t, dedupCount, "first-hop disconnect drain timeout must NOT write usage_billing_dedup")

	var terminalSeen, toolWait bool
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT terminal_seen, tool_wait FROM tool_gateway_run_holds WHERE account_id = $1 AND session_digest = $2`, accountID, sessDigest[:]).Scan(&terminalSeen, &toolWait))
	require.True(t, terminalSeen, "hold must advance to terminal_seen=true")
	require.False(t, toolWait)

	var anchorCount, anchorIn, anchorOut int
	var anchorCost float64
	var anchorKeyID int64
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0), COALESCE(SUM(actual_cost),0), COALESCE(MIN(api_key_id),0)
		 FROM usage_logs WHERE user_id = $1 AND account_id = $2 AND session_id = $3`,
		user.ID, accountID, sessionID,
	).Scan(&anchorCount, &anchorIn, &anchorOut, &anchorCost, &anchorKeyID))
	require.Equal(t, 1, anchorCount, "must persist exactly one 0-token attribution anchor row in usage_logs")
	require.Zero(t, anchorIn)
	require.Zero(t, anchorOut)
	require.Zero(t, anchorCost)
	require.Equal(t, key.ID, anchorKeyID)

	// 4. Push carryover receipt (5x30K haiku-5-5 call_tiers) via real POST /cells/sync.
	carryPayload := map[string]any{
		"schema_version":   1,
		"node_id":          nodeID,
		"ingress_base_url": origin,
		"target_group_id":  group.ID,
		"snapshot_only":    true,
		"cells": []map[string]any{{
			"cell_id": "cell-01",
			"carryover_receipts": []map[string]any{{
				"carryover_id":            carryID,
				"session_id":              sessionID,
				"model":                   "claude-haiku-5-5",
				"input_tokens":            5000,
				"output_tokens":           2000,
				"cache_read_input_tokens": 145000,
				"call_count":              5,
				"max_call_input_tokens":   30000,
				"call_tiers": []map[string]any{{
					"max_total_input":         30000,
					"input_tokens":            5000,
					"output_tokens":           2000,
					"cache_read_input_tokens": 145000,
				}},
				"observed_at": time.Now().UTC().Format(time.RFC3339),
			}},
		}},
	}
	firstSync := postSync(carryPayload)
	require.Equal(t, []string{carryID}, firstSync.Items[0].SettledCarryoverIDs,
		"first-hop abandoned session must attribute via 0-token usage_logs anchor and settle via /cells/sync")

	// claude-haiku-5-5 1x rates (5x30K <= 100K -> 1x, NOT 5x):
	// 5000*0.1e-6 + 2000*0.5e-6 + 145000*0.01e-6 = 0.0005 + 0.001 + 0.00145 = 0.00295
	want1x := 5000*0.1e-6 + 2000*0.5e-6 + 145000*0.01e-6
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 10.0-want1x, balance, 1e-10, "must settle exactly once at 1x rate (zero 5x mischarge, zero double-billing)")

	var settledCount int
	var settledLongCtx bool
	var settledKeyID int64
	require.NoError(t, integrationDB.QueryRowContext(ctx,
		`SELECT COUNT(*), BOOL_OR(long_context_billing_applied), MIN(api_key_id)
		 FROM usage_logs WHERE user_id = $1 AND account_id = $2 AND session_id = $3 AND input_tokens = 5000 AND output_tokens = 2000`,
		user.ID, accountID, sessionID,
	).Scan(&settledCount, &settledLongCtx, &settledKeyID))
	require.Equal(t, 1, settledCount)
	require.False(t, settledLongCtx)
	require.Equal(t, key.ID, settledKeyID)

	// 5. Idempotent replay of the exact same carryover receipt -> 0 extra debit.
	replaySync := postSync(carryPayload)
	require.Equal(t, []string{carryID}, replaySync.Items[0].SettledCarryoverIDs)
	require.NoError(t, integrationDB.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1`, user.ID).Scan(&balance))
	require.InDelta(t, 10.0-want1x, balance, 1e-10, "duplicate carryover replay must deduct zero extra balance")
}
