package cellgateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const (
	memProvisionalHoldTTL = 15 * time.Minute
	memTerminalHoldTTL    = 5 * time.Minute
	memActiveHoldTTL      = 35 * time.Minute
	memBindingTTL         = 720 * time.Hour
)

// MemGroup describes a traffic group in MemCellLedgerAdapter.
type MemGroup struct {
	ID          int64
	Name        string
	Description string
	Platform    string
}

type memRunHold struct {
	AccountID     int64
	Target        [32]byte
	GroupID       int64
	UserID        int64
	SessionDigest [32]byte
	Fence         string
	FreshHold     bool
	Provisional   bool
	AcceptedOrder int64
	TerminalSeen  bool
	ToolWait      bool
	UpdatedAt     time.Time
}

type memRunPost struct {
	Ordinal       int64
	Fence         string
	AccountID     int64
	SessionDigest [32]byte
	Accepted      bool
	CreatedAt     time.Time
}

type memSessionBinding struct {
	GroupID   int64
	SessionID string
	UserID    int64
	AccountID int64
	Target    [32]byte
	ExpiresAt time.Time
	CreatedAt time.Time
	UpdatedAt time.Time
}

type memStickyLatch struct {
	ExpiresAt time.Time
}

type memTransition struct {
	AccountID   int64     `json:"account_id"`
	BindingGen  any       `json:"binding_gen"`
	FromState   string    `json:"from_state"`
	ToState     string    `json:"to_state"`
	Reason      string    `json:"reason"`
	OperationID string    `json:"operation_id,omitempty"`
	Actor       string    `json:"actor"`
	At          time.Time `json:"at"`
}

// MemCellLedgerAdapter is a stateful concurrency-safe in-memory implementation
// of CellLedgerPort for -tags=unit tests (satisfying RunCellLedgerContractSuite).
type MemCellLedgerAdapter struct {
	mu                           sync.Mutex
	nowFn                        func() time.Time
	customClock                  bool
	nextAccountID                int64
	nextGroupID                  int64
	nextPostOrdinal              int64
	groups                       map[int64]*MemGroup
	accounts                     map[int64]*CellAccount
	admissions                   map[int64][32]byte
	owners                       map[[32]byte]int64
	bindings                     map[string]*memSessionBinding
	holds                        map[string]*memRunHold
	posts                        map[string]*memRunPost
	stickyLatches                map[string]memStickyLatch
	groupStickyPolicies          map[string]StickyPolicy
	platformSchedulingThresholds map[string]int
	projectionErr                error
}

// NewMemCellLedgerAdapter constructs a ready-to-use MemCellLedgerAdapter.
func NewMemCellLedgerAdapter() *MemCellLedgerAdapter {
	return &MemCellLedgerAdapter{
		nowFn:           time.Now,
		nextAccountID:   100,
		nextGroupID:     10,
		nextPostOrdinal: 0,
		groups:          make(map[int64]*MemGroup),
		accounts:        make(map[int64]*CellAccount),
		admissions:      make(map[int64][32]byte),
		owners:          make(map[[32]byte]int64),
		bindings:        make(map[string]*memSessionBinding),
		holds:           make(map[string]*memRunHold),
		posts:           make(map[string]*memRunPost),
		stickyLatches:   make(map[string]memStickyLatch),
	}
}

func (m *MemCellLedgerAdapter) now() time.Time {
	if m.nowFn != nil {
		return m.nowFn()
	}
	return time.Now()
}

// Now returns the adapter's current clock time safely under m.mu.
func (m *MemCellLedgerAdapter) Now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now()
}

// SetNow overrides the internal clock used by MemCellLedgerAdapter.
func (m *MemCellLedgerAdapter) SetNow(fn func() time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nowFn = fn
	m.customClock = fn != nil
}

// SetUpdateProjectionError injects an optional error on UpdateCellProjection for failure testing.
func (m *MemCellLedgerAdapter) SetUpdateProjectionError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.projectionErr = err
}

// SetGroupStickyPoliciesJSON configures per-group sticky policies from raw JSON.
func (m *MemCellLedgerAdapter) SetGroupStickyPoliciesJSON(raw string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groupStickyPolicies = ParseGroupStickyPoliciesJSON(raw)
}

// SetPlatformSchedulingThreshold configures a platform-level scheduling threshold (1..100, or 0 to clear).
func (m *MemCellLedgerAdapter) SetPlatformSchedulingThreshold(platform string, threshold int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.platformSchedulingThresholds == nil {
		m.platformSchedulingThresholds = make(map[string]int)
	}
	key := strings.ToLower(strings.TrimSpace(platform))
	if threshold <= 0 {
		delete(m.platformSchedulingThresholds, key)
		return
	}
	m.platformSchedulingThresholds[key] = threshold
}

// SetPlatformSchedulingThresholdsJSON configures platform scheduling thresholds from raw JSON.
func (m *MemCellLedgerAdapter) SetPlatformSchedulingThresholdsJSON(raw string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	pct := ParsePlatformSchedulingThresholdJSON(raw, domain.PlatformAnthropic)
	if m.platformSchedulingThresholds == nil {
		m.platformSchedulingThresholds = make(map[string]int)
	}
	if pct <= 0 {
		delete(m.platformSchedulingThresholds, domain.PlatformAnthropic)
		return
	}
	m.platformSchedulingThresholds[domain.PlatformAnthropic] = pct
}

// PutGroup registers or updates a traffic group in memory.
func (m *MemCellLedgerAdapter) PutGroup(g MemGroup) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if g.ID <= 0 {
		m.nextGroupID++
		g.ID = m.nextGroupID
	} else if g.ID > m.nextGroupID {
		m.nextGroupID = g.ID
	}
	if g.Platform == "" {
		g.Platform = domain.PlatformAnthropic
	}
	cp := g
	m.groups[g.ID] = &cp
	return g.ID
}

// PutAccount registers or replaces an account in memory.
func (m *MemCellLedgerAdapter) PutAccount(acc CellAccount) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if acc.ID <= 0 {
		m.nextAccountID++
		acc.ID = m.nextAccountID
	} else if acc.ID > m.nextAccountID {
		m.nextAccountID = acc.ID
	}
	cp := cloneCellAccount(&acc)
	m.accounts[acc.ID] = cp
	return acc.ID
}

// BindAccountGroups updates an account's group memberships and refreshes sticky latches.
func (m *MemCellLedgerAdapter) BindAccountGroups(accountID int64, groupIDs []int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	acc, ok := m.accounts[accountID]
	if !ok {
		return
	}
	acc.GroupIDs = deduplicatePositiveIDs(groupIDs)
	m.refreshAccountStickyLatchesLocked(acc, m.now())
}

// InjectLegacyStickyExtra writes raw sticky keys into an account's extra map for migration tests.
func (m *MemCellLedgerAdapter) InjectLegacyStickyExtra(accountID int64, enter, exit float64, adminSource bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	acc, ok := m.accounts[accountID]
	if !ok {
		return
	}
	if acc.Extra == nil {
		acc.Extra = make(map[string]any)
	}
	delete(acc.Extra, NodeStickyEnterExtraKey)
	delete(acc.Extra, NodeStickyExitExtraKey)
	acc.Extra[AdminStickyEnterExtraKey] = enter
	acc.Extra[AdminStickyExitExtraKey] = exit
	if adminSource {
		acc.Extra[StickyOverrideSourceExtraKey] = StickyOverrideSourceAdmin
	} else {
		delete(acc.Extra, StickyOverrideSourceExtraKey)
	}
}

// InspectHoldView returns the raw hold state for contract assertions.
func (m *MemCellLedgerAdapter) InspectHoldView(accountID int64, sessionID string) (exists, provisional bool, fence string, acceptedOrder int64, terminalSeen, toolWait bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := sha256.Sum256([]byte(sessionID))
	h, ok := m.holds[memHoldKey(accountID, d)]
	if !ok {
		return false, false, "", 0, false, false
	}
	return true, h.Provisional, h.Fence, h.AcceptedOrder, h.TerminalSeen, h.ToolWait
}

// CountSessionPosts returns the count of active run_posts rows for (accountID, sessionID).
func (m *MemCellLedgerAdapter) CountSessionPosts(accountID int64, sessionID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := sha256.Sum256([]byte(sessionID))
	n := 0
	for _, p := range m.posts {
		if p.AccountID == accountID && p.SessionDigest == d {
			n++
		}
	}
	return n
}

// InspectBinding returns the bound accountID and whether an unexpired 30d binding exists.
func (m *MemCellLedgerAdapter) InspectBinding(groupID int64, sessionID string) (int64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.bindings[memBindingKey(groupID, sessionID)]
	if !ok || !b.ExpiresAt.After(m.now()) {
		return 0, false
	}
	return b.AccountID, true
}

// SyncAccountState refreshes an existing account's mutable fields in memory without altering admission digests.
func (m *MemCellLedgerAdapter) SyncAccountState(acc CellAccount) {
	if m == nil || acc.ID <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.accounts[acc.ID]; ok {
		cp := cloneCellAccount(&acc)
		if len(cp.GroupIDs) == 0 && len(existing.GroupIDs) > 0 {
			cp.GroupIDs = append([]int64(nil), existing.GroupIDs...)
		}
		m.accounts[acc.ID] = cp
	}
}

// SeedSessionOwner records sessionID ownership for userID in memory.
func (m *MemCellLedgerAdapter) SeedSessionOwner(sessionID string, userID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := sha256.Sum256([]byte(sessionID))
	m.owners[d] = userID
}

// SeedSessionBinding writes a 30d sticky session binding and owner record in memory.
func (m *MemCellLedgerAdapter) SeedSessionBinding(groupID, userID int64, sessionID string, accountID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if !m.customClock {
		for _, existing := range m.bindings {
			if existing.GroupID == groupID && existing.UserID == userID && !existing.UpdatedAt.Before(now) {
				now = existing.UpdatedAt.Add(time.Nanosecond)
			}
		}
	}
	var target [32]byte
	if acc, ok := m.accounts[accountID]; ok {
		target = acc.TargetDigest()
	}
	d := sha256.Sum256([]byte(sessionID))
	m.owners[d] = userID
	m.bindings[memBindingKey(groupID, sessionID)] = &memSessionBinding{
		GroupID:   groupID,
		SessionID: sessionID,
		UserID:    userID,
		AccountID: accountID,
		Target:    target,
		ExpiresAt: now.Add(memBindingTTL),
		CreatedAt: now,
		UpdatedAt: now,
	}
}

// SeedActiveParentHold seeds both a 30d sticky binding and a confirmed non-provisional active run_hold.
func (m *MemCellLedgerAdapter) SeedActiveParentHold(groupID, userID int64, sessionID string, accountID int64, toolWait bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	var target [32]byte
	if acc, ok := m.accounts[accountID]; ok {
		target = acc.TargetDigest()
	}
	d := sha256.Sum256([]byte(sessionID))
	m.owners[d] = userID
	m.bindings[memBindingKey(groupID, sessionID)] = &memSessionBinding{
		GroupID:   groupID,
		SessionID: sessionID,
		UserID:    userID,
		AccountID: accountID,
		Target:    target,
		ExpiresAt: now.Add(memBindingTTL),
		CreatedAt: now,
		UpdatedAt: now,
	}
	m.holds[memHoldKey(accountID, d)] = &memRunHold{
		AccountID:     accountID,
		Target:        target,
		GroupID:       groupID,
		UserID:        userID,
		SessionDigest: d,
		Fence:         NewFenceUUID(),
		FreshHold:     true,
		Provisional:   false,
		AcceptedOrder: 1,
		TerminalSeen:  false,
		ToolWait:      toolWait,
		UpdatedAt:     now,
	}
}

// TotalActiveHolds returns the total count of active run_holds across all accounts.
func (m *MemCellLedgerAdapter) TotalActiveHolds() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.holds)
}

// TotalActivePosts returns the total count of active run_posts across all accounts.
func (m *MemCellLedgerAdapter) TotalActivePosts() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.posts)
}

// TotalBindings returns the total count of unexpired 30d session bindings.
func (m *MemCellLedgerAdapter) TotalBindings() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	n := 0
	for _, b := range m.bindings {
		if b.ExpiresAt.After(now) {
			n++
		}
	}
	return n
}

func memHoldKey(accountID int64, sessionDigest [32]byte) string {
	return fmt.Sprintf("%d:%x", accountID, sessionDigest)
}

func memBindingKey(groupID int64, sessionID string) string {
	return fmt.Sprintf("%d:%s", groupID, sessionID)
}

func cloneJSONMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	raw, err := json.Marshal(src)
	if err != nil {
		return maps.Clone(src)
	}
	var dst map[string]any
	if err := json.Unmarshal(raw, &dst); err != nil {
		return maps.Clone(src)
	}
	return dst
}

func cloneCellAccount(a *CellAccount) *CellAccount {
	if a == nil {
		return nil
	}
	cp := *a
	cp.GroupIDs = append([]int64(nil), a.GroupIDs...)
	cp.Credentials = cloneJSONMap(a.Credentials)
	cp.Extra = cloneJSONMap(a.Extra)
	if a.ExpiresAt != nil {
		t := *a.ExpiresAt
		cp.ExpiresAt = &t
	}
	if a.RateLimitResetAt != nil {
		t := *a.RateLimitResetAt
		cp.RateLimitResetAt = &t
	}
	if a.OverloadUntil != nil {
		t := *a.OverloadUntil
		cp.OverloadUntil = &t
	}
	if a.TempUnschedulableUntil != nil {
		t := *a.TempUnschedulableUntil
		cp.TempUnschedulableUntil = &t
	}
	return &cp
}

func deduplicatePositiveIDs(ids []int64) []int64 {
	if len(ids) == 0 {
		return nil
	}
	seen := make(map[int64]struct{}, len(ids))
	out := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// GetAccount returns a cloned CellAccount by ID.
func (m *MemCellLedgerAdapter) GetAccount(_ context.Context, accountID int64) (*CellAccount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	acc, ok := m.accounts[accountID]
	if !ok {
		return nil, infraerrors.NotFound("ACCOUNT_NOT_FOUND", "Account not found")
	}
	return cloneCellAccount(acc), nil
}

// IsAdmitted reports whether accountID is admitted for exact target digest.
func (m *MemCellLedgerAdapter) IsAdmitted(_ context.Context, accountID int64, target [32]byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.admissions[accountID]
	return ok && d == target, nil
}

// IsGroupStickyLatched reports whether tg_sticky:<acc>:<grp> is currently latched and unexpired.
func (m *MemCellLedgerAdapter) IsGroupStickyLatched(_ context.Context, accountID, groupID int64) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.isGroupStickyLatchedLocked(accountID, groupID, m.now()), nil
}

func (m *MemCellLedgerAdapter) isGroupStickyLatchedLocked(accountID, groupID int64, now time.Time) bool {
	key := StickyLatchKey(accountID, groupID)
	latch, ok := m.stickyLatches[key]
	if !ok {
		return false
	}
	if !latch.ExpiresAt.After(now) {
		delete(m.stickyLatches, key)
		return false
	}
	return true
}

func (m *MemCellLedgerAdapter) refreshAccountStickyLatchesLocked(acc *CellAccount, now time.Time) {
	if acc == nil || !acc.IsToolGateway() {
		return
	}
	for _, gid := range acc.GroupIDs {
		desc := ""
		if g, ok := m.groups[gid]; ok && g != nil {
			desc = g.Description
		}
		gp := ResolveGroupStickyPolicyFromSources(m.groupStickyPolicies, gid, desc)
		wasLatched := m.isGroupStickyLatchedLocked(acc.ID, gid, now)
		latched, ttl := ComputeGroupStickyLatchStateWithConcurrency(acc.ID, acc.Extra, acc.Concurrency, now, gp, wasLatched)
		key := StickyLatchKey(acc.ID, gid)
		if latched {
			m.stickyLatches[key] = memStickyLatch{ExpiresAt: now.Add(ttl)}
		} else {
			delete(m.stickyLatches, key)
		}
	}
}

// GroupMode classifies groupID's Cell composition and existing session binding/hold.
func (m *MemCellLedgerAdapter) GroupMode(_ context.Context, groupID int64, sessionID string) (GroupMode, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	var cells, ordinary, route bool
	for _, acc := range m.accounts {
		if !slices.Contains(acc.GroupIDs, groupID) {
			continue
		}
		if acc.IsToolGateway() {
			cells = true
		} else {
			ordinary = true
		}
	}
	if sessionID != "" {
		if b, ok := m.bindings[memBindingKey(groupID, sessionID)]; ok && b.ExpiresAt.After(now) {
			route = true
		}
		if !route {
			d := sha256.Sum256([]byte(sessionID))
			for _, h := range m.holds {
				if h.GroupID == groupID && h.SessionDigest == d {
					route = true
					break
				}
			}
		}
	}
	if route || (cells && !ordinary) {
		return GroupModeDedicated, nil
	}
	if cells {
		return GroupModeMixed, nil
	}
	return GroupModeOrdinary, nil
}

// CellIDs lists ToolGateway Cell account IDs in groupID (or all groups if groupID == 0).
func (m *MemCellLedgerAdapter) CellIDs(_ context.Context, groupID int64) ([]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ids []int64
	for id, acc := range m.accounts {
		if !acc.IsToolGateway() {
			continue
		}
		if groupID == 0 || slices.Contains(acc.GroupIDs, groupID) {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

// LookupSession looks up an existing confirmed 30-day session binding or busy provisional hold.
func (m *MemCellLedgerAdapter) LookupSession(_ context.Context, key SessionKey) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lookupSessionLocked(key, m.now())
}

func (m *MemCellLedgerAdapter) lookupSessionLocked(key SessionKey, now time.Time) (int64, error) {
	d := sha256.Sum256([]byte(key.ID))
	owner, hasOwner := m.owners[d]
	if !hasOwner {
		for _, h := range m.holds {
			if h.SessionDigest == d {
				if h.UserID != key.User {
					return 0, ErrCellSessionOwner
				}
				return 0, ErrCellBusy
			}
		}
		return 0, nil
	}
	if owner != key.User {
		return 0, ErrCellSessionOwner
	}
	b, ok := m.bindings[memBindingKey(key.Group, key.ID)]
	if !ok || !b.ExpiresAt.After(now) {
		return 0, nil
	}
	return b.AccountID, nil
}

// SnapshotFleet returns a unified read snapshot of group mode, bound session, candidates,
// tenant affinity, active holds, and sticky latches.
func (m *MemCellLedgerAdapter) SnapshotFleet(ctx context.Context, req FleetSnapshotRequest) (*FleetSnapshot, error) {
	var mode GroupMode
	var err error
	if req.GroupID > 0 {
		if cached, ok := PreflightFromContext(ctx); ok {
			mode = cached.Mode
		} else {
			mode, err = m.GroupMode(ctx, req.GroupID, req.SessionID)
			if err != nil {
				return nil, err
			}
		}
	}
	var boundID int64
	if req.SessionID != "" && req.UserID > 0 && req.GroupID > 0 {
		boundID, err = m.LookupSession(ctx, SessionKey{Group: req.GroupID, User: req.UserID, ID: req.SessionID})
		if err != nil {
			return nil, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()

	snap := &FleetSnapshot{
		Mode:           mode,
		BoundAccountID: boundID,
		Activity:       make(map[int64]ActivitySnapshot),
		StickyLatches:  make(map[int64]bool),
	}

	candidateFilter := make(map[int64]struct{}, len(req.CandidateAccountIDs))
	for _, id := range req.CandidateAccountIDs {
		candidateFilter[id] = struct{}{}
	}

	var accIDs []int64
	for id, acc := range m.accounts {
		if !acc.IsToolGateway() {
			continue
		}
		if req.GroupID > 0 && !slices.Contains(acc.GroupIDs, req.GroupID) {
			continue
		}
		if len(candidateFilter) > 0 {
			if _, ok := candidateFilter[id]; !ok {
				continue
			}
		}
		accIDs = append(accIDs, id)
	}
	sort.Slice(accIDs, func(i, j int) bool { return accIDs[i] < accIDs[j] })

	for _, id := range accIDs {
		snap.Accounts = append(snap.Accounts, *cloneCellAccount(m.accounts[id]))
		if req.GroupID > 0 {
			snap.StickyLatches[id] = m.isGroupStickyLatchedLocked(id, req.GroupID, now)
		}
		snap.Activity[id] = m.activityForAccountLocked(id, req.GroupID, now)
	}
	if req.GroupID > 0 && req.UserID > 0 {
		warm := m.tenantWarmAffinityLocked(req.GroupID, req.UserID, now)
		snap.WarmAffinity = warm
		if len(warm) > 0 {
			ids := make([]int64, len(warm))
			for i := range warm {
				ids[i] = warm[i].AccountID
			}
			snap.TenantAffinity = ids
		}
	}
	return snap, nil
}

func (m *MemCellLedgerAdapter) isHoldStaleLocked(h *memRunHold, now time.Time) bool {
	hasRecentPost := func(ttl time.Duration) bool {
		cutoff := now.Add(-ttl)
		for _, p := range m.posts {
			if p.AccountID == h.AccountID && p.SessionDigest == h.SessionDigest && p.CreatedAt.After(cutoff) {
				return true
			}
		}
		return false
	}
	switch {
	case h.Provisional:
		return !h.UpdatedAt.After(now.Add(-memProvisionalHoldTTL)) && !hasRecentPost(memProvisionalHoldTTL)
	case h.TerminalSeen:
		return !h.UpdatedAt.After(now.Add(-memTerminalHoldTTL)) && !hasRecentPost(memTerminalHoldTTL)
	default:
		return !h.UpdatedAt.After(now.Add(-memActiveHoldTTL)) && !hasRecentPost(memActiveHoldTTL)
	}
}

func (m *MemCellLedgerAdapter) activityForAccountLocked(accountID, groupID int64, now time.Time) ActivitySnapshot {
	activeHolds := 0
	totalHolds := 0
	users := make(map[int64]struct{})
	for _, h := range m.holds {
		if h.AccountID != accountID || m.isHoldStaleLocked(h, now) {
			continue
		}
		totalHolds++
		if h.TerminalSeen {
			continue
		}
		activeHolds++
		if groupID == 0 || h.GroupID == groupID {
			users[h.UserID] = struct{}{}
		}
	}
	twoHoursAgo := now.Add(-2 * time.Hour)
	for _, b := range m.bindings {
		if b.AccountID != accountID || (groupID > 0 && b.GroupID != groupID) {
			continue
		}
		if b.ExpiresAt.After(now) && !b.UpdatedAt.Before(twoHoursAgo) {
			users[b.UserID] = struct{}{}
		}
	}
	return ActivitySnapshot{
		ActiveHolds:           activeHolds,
		TotalHolds:            totalHolds,
		Recent2hDistinctUsers: len(users),
	}
}

func (m *MemCellLedgerAdapter) tenantWarmAffinityLocked(groupID, userID int64, now time.Time) []WarmAffinityEntry {
	type affScore struct {
		id   int64
		tier int
		last time.Time
	}
	byAcc := make(map[int64]affScore)
	for _, h := range m.holds {
		if h.GroupID == groupID && h.UserID == userID && !h.TerminalSeen && !m.isHoldStaleLocked(h, now) {
			cur := byAcc[h.AccountID]
			if cur.tier < 2 || h.UpdatedAt.After(cur.last) {
				last := cur.last
				if h.UpdatedAt.After(last) {
					last = h.UpdatedAt
				}
				byAcc[h.AccountID] = affScore{id: h.AccountID, tier: 2, last: last}
			}
		}
	}
	for _, b := range m.bindings {
		if b.GroupID == groupID && b.UserID == userID && b.ExpiresAt.After(now) {
			cur := byAcc[b.AccountID]
			if cur.tier == 0 {
				byAcc[b.AccountID] = affScore{id: b.AccountID, tier: 1, last: b.UpdatedAt}
			} else if b.UpdatedAt.After(cur.last) {
				cur.last = b.UpdatedAt
				byAcc[b.AccountID] = cur
			}
		}
	}
	scores := make([]affScore, 0, len(byAcc))
	for _, s := range byAcc {
		scores = append(scores, s)
	}
	sort.Slice(scores, func(i, j int) bool {
		if scores[i].tier != scores[j].tier {
			return scores[i].tier > scores[j].tier
		}
		if !scores[i].last.Equal(scores[j].last) {
			return scores[i].last.After(scores[j].last)
		}
		return scores[i].id < scores[j].id
	})
	if len(scores) > 16 {
		scores = scores[:16]
	}
	out := make([]WarmAffinityEntry, len(scores))
	for i, s := range scores {
		out[i] = WarmAffinityEntry{
			AccountID:         s.id,
			HasActiveUserHold: s.tier >= 2,
			LastSeenAt:        s.last,
			Rank:              i,
		}
	}
	return out
}

// SelectAndLease reserves a Cell segment and drives fn through the three-stage linear typestate.
func (m *MemCellLedgerAdapter) SelectAndLease(
	ctx context.Context,
	req LeaseRequest,
	fn func(ctx context.Context, seg *ProvisionalSegment) (LeaseDisposition, error),
) error {
	post, acc, err := m.beginLease(req.Post, req.Bound)
	if err != nil {
		return err
	}
	ops := SegmentBackendOps{
		Accept: func(_ context.Context, p CellPost) error {
			return m.acceptPost(p)
		},
		AbortOrPreBind: func(_ context.Context, p CellPost) error {
			return m.completePost(p, false, false, false)
		},
		CompleteTerminal: func(_ context.Context, p CellPost) error {
			return m.completePost(p, true, false, false)
		},
		CompleteToolWait: func(_ context.Context, p CellPost) error {
			return m.completeToolWait(p)
		},
		Retain: func(_ context.Context, p CellPost) error {
			return m.completePost(p, false, false, true)
		},
		SettleParentToolWait: func(_ context.Context, p CellPost) error {
			return m.completeCompactionSettledParent(p)
		},
		MarkTerminalKeepPost: func(_ context.Context, p CellPost) error {
			return m.markTerminalKeepPost(p)
		},
	}
	return DriveThreeStageLease(ctx, post, acc, ops, fn)
}

func (m *MemCellLedgerAdapter) maxMainSessionsLocked(acc *CellAccount) int {
	return EffectiveMaxMainSessions(acc.Extra)
}

func (m *MemCellLedgerAdapter) beginLease(p CellPost, bound bool) (CellPost, CellAccount, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()

	acc, ok := m.accounts[p.Account]
	if !ok || !acc.IsToolGateway() || !slices.Contains(acc.GroupIDs, p.Key.Group) {
		return p, CellAccount{}, ErrCellUnavailable
	}
	admittedTarget, admitted := m.admissions[p.Account]
	actualTarget := acc.TargetDigest()
	if p.Target == ([32]byte{}) {
		p.Target = actualTarget
	}
	if !admitted || admittedTarget != p.Target || actualTarget != p.Target {
		return p, CellAccount{}, ErrCellUnavailable
	}
	if p.Fence == "" {
		p.Fence = NewFenceUUID()
	}

	d := sha256.Sum256([]byte(p.Key.ID))
	existingHold, hasHold := m.holds[memHoldKey(p.Account, d)]
	p.ToolWait = hasHold && existingHold.Target == p.Target && existingHold.GroupID == p.Key.Group &&
		existingHold.UserID == p.Key.User && !existingHold.Provisional && !existingHold.TerminalSeen && existingHold.ToolWait
	confirmedRun := hasHold && existingHold.Target == p.Target && existingHold.GroupID == p.Key.Group &&
		existingHold.UserID == p.Key.User && !existingHold.Provisional && !existingHold.TerminalSeen && existingHold.AcceptedOrder > 0

	p.New = !bound
	p.PenetratesHardCooldown = bound && !p.CountOnly && p.ToolResult && (confirmedRun || p.ToolWait)

	stickyPolicy := p.StickyPolicy
	if stickyPolicy == nil && p.Key.Group > 0 {
		desc := ""
		if g, ok := m.groups[p.Key.Group]; ok && g != nil {
			desc = g.Description
		}
		stickyPolicy = ResolveGroupStickyPolicyFromSources(m.groupStickyPolicies, p.Key.Group, desc)
		p.StickyPolicy = stickyPolicy
	}
	if !p.PlatformSchedulingThresholdSet && p.PlatformSchedulingThreshold == 0 && len(m.platformSchedulingThresholds) > 0 {
		p.PlatformSchedulingThreshold = m.platformSchedulingThresholds[domain.PlatformAnthropic]
	}
	wasGroupSticky := m.isGroupStickyLatchedLocked(acc.ID, p.Key.Group, now)
	if !acc.admitsPost(p, now, wasGroupSticky) {
		return p, CellAccount{}, ErrCellUnavailable
	}
	if threshActive, threshUntil := acc.SchedulingThresholdDetail(p.Model, now, p.PlatformSchedulingThreshold); threshActive {
		if bound {
			return p, CellAccount{}, &CooldownError{State: "rate_limited", Until: threshUntil, Reason: "account_scheduling_threshold"}
		}
		return p, CellAccount{}, ErrCellUnavailable
	}
	if !p.PenetratesHardCooldown {
		if !NodeSchedulable(acc.Extra) {
			return p, CellAccount{}, ErrCellUnavailable
		}
		if cdState, cdUntil := acc.BaseHardCooldownDetail(p.Model, now); cdState != "" {
			if bound && (cdState == "rate_limited" || cdState == "overloaded") {
				return p, CellAccount{}, &CooldownError{State: cdState, Until: cdUntil}
			}
			return p, CellAccount{}, ErrCellUnavailable
		}
	}

	if owner, hasOwner := m.owners[d]; hasOwner && owner != p.Key.User {
		return p, CellAccount{}, ErrCellSessionOwner
	}

	b, hasBinding := m.bindings[memBindingKey(p.Key.Group, p.Key.ID)]
	if hasBinding && b.ExpiresAt.After(now) {
		if b.UserID != p.Key.User {
			return p, CellAccount{}, ErrCellSessionOwner
		}
		if !bound {
			return p, CellAccount{}, ErrCellBusy
		}
		if p.Account != b.AccountID || p.Target != b.Target {
			return p, CellAccount{}, ErrCellUnavailable
		}
	} else if bound {
		return p, CellAccount{}, ErrCellUnavailable
	}

	if bound && p.CountOnly {
		return p, *cloneCellAccount(acc), nil
	}

	if hasHold {
		if existingHold.Target != p.Target || existingHold.GroupID != p.Key.Group || existingHold.UserID != p.Key.User {
			return p, CellAccount{}, ErrCellBusy
		}
		if !bound || existingHold.Provisional {
			return p, CellAccount{}, ErrCellBusy
		}
		p.CreatedHold = false
	} else {
		// Session digest uniqueness across accounts on run_holds.
		for _, h := range m.holds {
			if h.SessionDigest == d {
				return p, CellAccount{}, ErrCellBusy
			}
		}
		activeHolds := 0
		for _, h := range m.holds {
			if h.AccountID == p.Account {
				activeHolds++
			}
		}
		if activeHolds >= m.maxMainSessionsLocked(acc) {
			return p, CellAccount{}, ErrCellBusy
		}
		m.holds[memHoldKey(p.Account, d)] = &memRunHold{
			AccountID:     p.Account,
			Target:        p.Target,
			GroupID:       p.Key.Group,
			UserID:        p.Key.User,
			SessionDigest: d,
			Fence:         p.Fence,
			FreshHold:     true,
			Provisional:   !bound,
			UpdatedAt:     now,
		}
		p.CreatedHold = true
	}

	m.nextPostOrdinal++
	m.posts[p.Fence] = &memRunPost{
		Ordinal:       m.nextPostOrdinal,
		Fence:         p.Fence,
		AccountID:     p.Account,
		SessionDigest: d,
		Accepted:      false,
		CreatedAt:     now,
	}
	return p, *cloneCellAccount(acc), nil
}

func (m *MemCellLedgerAdapter) acceptPost(p CellPost) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	d := sha256.Sum256([]byte(p.Key.ID))

	if !p.CountOnly || p.New {
		h, hasHold := m.holds[memHoldKey(p.Account, d)]
		postRow, hasPost := m.posts[p.Fence]
		if !hasHold || !hasPost || h.Target != p.Target || h.GroupID != p.Key.Group || h.UserID != p.Key.User || postRow.AccountID != h.AccountID || postRow.SessionDigest != h.SessionDigest {
			return ErrCellUnavailable
		}
		if p.SubScope && !p.CreatedHold {
			h.UpdatedAt = now
		} else {
			h.Provisional = false
			if postRow.Ordinal >= h.AcceptedOrder {
				h.Fence = postRow.Fence
				h.ToolWait = false
			}
			if postRow.Ordinal > h.AcceptedOrder {
				h.TerminalSeen = false
				h.AcceptedOrder = postRow.Ordinal
			}
			h.UpdatedAt = now
		}
		postRow.Accepted = true
	}

	if p.New && p.SideRequest {
		return nil
	}

	bKey := memBindingKey(p.Key.Group, p.Key.ID)
	if p.New {
		if existingOwner, ok := m.owners[d]; ok {
			if existingOwner != p.Key.User {
				return ErrCellSessionOwner
			}
		} else {
			m.owners[d] = p.Key.User
		}
		if existing, ok := m.bindings[bKey]; ok {
			if existing.UserID != p.Key.User || existing.ExpiresAt.After(now) {
				return ErrCellUnavailable
			}
		}
		m.bindings[bKey] = &memSessionBinding{
			GroupID:   p.Key.Group,
			SessionID: p.Key.ID,
			UserID:    p.Key.User,
			AccountID: p.Account,
			Target:    p.Target,
			ExpiresAt: now.Add(memBindingTTL),
			CreatedAt: now,
			UpdatedAt: now,
		}
		return nil
	}

	existing, ok := m.bindings[bKey]
	if !ok || existing.UserID != p.Key.User || existing.AccountID != p.Account || existing.Target != p.Target || !existing.ExpiresAt.After(now) {
		return ErrCellUnavailable
	}
	existing.ExpiresAt = now.Add(memBindingTTL)
	existing.UpdatedAt = now
	return nil
}

func (m *MemCellLedgerAdapter) completeToolWait(p CellPost) error {
	if p.SubScope && !p.CreatedHold {
		m.mu.Lock()
		defer m.mu.Unlock()
		d := sha256.Sum256([]byte(p.Key.ID))
		h, hasHold := m.holds[memHoldKey(p.Account, d)]
		postRow, hasPost := m.posts[p.Fence]
		if !hasHold || !hasPost || h.Target != p.Target || h.GroupID != p.Key.Group || h.UserID != p.Key.User || postRow.AccountID != h.AccountID || postRow.SessionDigest != h.SessionDigest {
			return nil
		}
		// Joined sub-scope retires ONLY its own run_posts row without altering parent hold fields!
		delete(m.posts, p.Fence)
		return nil
	}
	return m.completePost(p, false, true, false)
}

func (m *MemCellLedgerAdapter) completeCompactionSettledParent(p CellPost) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	d := sha256.Sum256([]byte(p.Key.ID))
	hKey := memHoldKey(p.Account, d)
	h, hasHold := m.holds[hKey]
	postRow, hasPost := m.posts[p.Fence]
	if !hasHold || !hasPost || h.Target != p.Target || h.GroupID != p.Key.Group || h.UserID != p.Key.User || postRow.AccountID != h.AccountID || postRow.SessionDigest != h.SessionDigest {
		return nil
	}
	ordinal := postRow.Ordinal
	delete(m.posts, p.Fence)

	if (h.Fence == p.Fence && h.AcceptedOrder == ordinal) || (h.ToolWait && h.AcceptedOrder < ordinal) {
		h.TerminalSeen = true
		h.ToolWait = false
		h.UpdatedAt = now
		for fence, other := range m.posts {
			if other.AccountID == h.AccountID && other.SessionDigest == h.SessionDigest && other.Accepted && other.Ordinal < h.AcceptedOrder {
				delete(m.posts, fence)
			}
		}
	}

	if h.Target == p.Target && (h.TerminalSeen || (h.AcceptedOrder == 0 && h.FreshHold)) {
		hasRemainingPosts := false
		for _, other := range m.posts {
			if other.AccountID == h.AccountID && other.SessionDigest == h.SessionDigest {
				hasRemainingPosts = true
				break
			}
		}
		if !hasRemainingPosts {
			delete(m.holds, hKey)
		}
	}
	return nil
}

func (m *MemCellLedgerAdapter) markTerminalKeepPost(p CellPost) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	d := sha256.Sum256([]byte(p.Key.ID))
	h, hasHold := m.holds[memHoldKey(p.Account, d)]
	postRow, hasPost := m.posts[p.Fence]
	if !hasHold || !hasPost || h.Target != p.Target || h.GroupID != p.Key.Group || h.UserID != p.Key.User || postRow.AccountID != h.AccountID || postRow.SessionDigest != h.SessionDigest {
		return nil
	}
	// Keep m.posts[p.Fence] intact for 5m cellTerminalHoldTTL physical slot protection.
	if h.Fence == p.Fence && h.AcceptedOrder == postRow.Ordinal {
		h.TerminalSeen = true
		h.ToolWait = false
		h.UpdatedAt = now
	}
	return nil
}

func (m *MemCellLedgerAdapter) completePost(p CellPost, terminal, waiting, touchHold bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	d := sha256.Sum256([]byte(p.Key.ID))
	hKey := memHoldKey(p.Account, d)
	h, hasHold := m.holds[hKey]
	postRow, hasPost := m.posts[p.Fence]
	if !hasHold || !hasPost || h.Target != p.Target || h.GroupID != p.Key.Group || h.UserID != p.Key.User || postRow.AccountID != h.AccountID || postRow.SessionDigest != h.SessionDigest {
		return nil
	}
	ordinal := postRow.Ordinal
	delete(m.posts, p.Fence)

	if waiting {
		if h.AcceptedOrder == ordinal {
			h.TerminalSeen = false
			h.ToolWait = true
			h.UpdatedAt = now
		}
	}
	if terminal {
		if h.Fence == p.Fence && h.AcceptedOrder == ordinal {
			h.TerminalSeen = true
			h.UpdatedAt = now
			for fence, other := range m.posts {
				if other.AccountID == h.AccountID && other.SessionDigest == h.SessionDigest && other.Accepted && other.Ordinal < h.AcceptedOrder {
					delete(m.posts, fence)
				}
			}
		}
	} else if touchHold {
		h.UpdatedAt = now
	}

	if h.Target == p.Target && (h.TerminalSeen || (h.AcceptedOrder == 0 && h.FreshHold)) {
		hasRemainingPosts := false
		for _, other := range m.posts {
			if other.AccountID == h.AccountID && other.SessionDigest == h.SessionDigest {
				hasRemainingPosts = true
				break
			}
		}
		if !hasRemainingPosts {
			delete(m.holds, hKey)
		}
	}
	return nil
}

type memWaiter struct{}

func (memWaiter) First(_ context.Context) (bool, error) { return true, nil }
func (memWaiter) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(10 * time.Millisecond):
		return nil
	}
}
func (memWaiter) Close() {}

// JoinQueue joins an in-memory queue waiter.
func (m *MemCellLedgerAdapter) JoinQueue(_ context.Context, _ int64, _ int) (QueueWaiter, error) {
	return memWaiter{}, nil
}

// WakeQueue wakes waiting queue subscribers (no-op in memory).
func (m *MemCellLedgerAdapter) WakeQueue(_ context.Context, _ int64) error { return nil }

// PlatformSchedulingThreshold returns the configured platform-level scheduling threshold (1..100, or 0 when unset).
func (m *MemCellLedgerAdapter) PlatformSchedulingThreshold(_ context.Context, platform string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.platformSchedulingThresholds == nil {
		return 0
	}
	return m.platformSchedulingThresholds[strings.ToLower(strings.TrimSpace(platform))]
}

// ReleaseStoppedToolWaitHold releases an orphaned tool_wait hold strictly after
// a confirmed main/branch stop-run, without deleting 30-day sticky session
// bindings or any hold that still has active run_posts.
func (m *MemCellLedgerAdapter) ReleaseStoppedToolWaitHold(_ context.Context, accountID int64, sessionID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if accountID <= 0 || sessionID == "" {
		return nil
	}
	d := sha256.Sum256([]byte(sessionID))
	key := memHoldKey(accountID, d)
	h, ok := m.holds[key]
	if !ok || !h.ToolWait {
		return nil
	}
	for _, p := range m.posts {
		if p.AccountID == accountID && p.SessionDigest == d {
			return nil
		}
	}
	delete(m.holds, key)
	return nil
}

// Prune removes expired 30d bindings and stale run holds.
func (m *MemCellLedgerAdapter) Prune(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	for k, b := range m.bindings {
		if !b.ExpiresAt.After(now) {
			delete(m.bindings, k)
		}
	}
	for k, h := range m.holds {
		if m.isHoldStaleLocked(h, now) {
			for fence, p := range m.posts {
				if p.AccountID == h.AccountID && p.SessionDigest == h.SessionDigest {
					delete(m.posts, fence)
				}
			}
			delete(m.holds, k)
		}
	}
	return nil
}

// InspectFleetStatus returns batched admission flags and active non-expired run-hold counts.
func (m *MemCellLedgerAdapter) InspectFleetStatus(_ context.Context, accountIDs []int64) (FleetStatusMaps, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	out := FleetStatusMaps{
		Admitted:       make(map[int64]bool),
		ActiveRunHolds: make(map[int64]int),
	}
	for _, id := range deduplicatePositiveIDs(accountIDs) {
		acc, ok := m.accounts[id]
		if !ok || !acc.IsToolGateway() {
			continue
		}
		if d, has := m.admissions[id]; has && d == acc.TargetDigest() {
			out.Admitted[id] = true
		}
		count := 0
		for _, h := range m.holds {
			if h.AccountID == id && !h.TerminalSeen && !m.isHoldStaleLocked(h, now) {
				count++
			}
		}
		if count > 0 {
			out.ActiveRunHolds[id] = count
		}
	}
	return out, nil
}

// AdmitCell validates and admits an account's current target digest.
func (m *MemCellLedgerAdapter) AdmitCell(_ context.Context, accountID int64) (*AdmissionReceipt, error) {
	if accountID <= 0 {
		return nil, infraerrors.BadRequest("INVALID_ACCOUNT_ID", "account id must be > 0")
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	acc, ok := m.accounts[accountID]
	if !ok {
		return nil, infraerrors.NotFound("ACCOUNT_NOT_FOUND", "Account not found")
	}
	if !acc.IsToolGateway() {
		return nil, infraerrors.BadRequest("NOT_TOOL_GATEWAY_ACCOUNT", "Account is not a ToolGateway Cell account")
	}
	if ExtraBool(acc.Extra, "non_residential_test") && strings.ToLower(strings.TrimSpace(acc.ExtraString("auth_mode"))) != "env" {
		for _, gid := range acc.GroupIDs {
			if g, exists := m.groups[gid]; exists && IsProductionGroup(g.Name, g.Description) {
				return nil, infraerrors.BadRequest("NON_RESIDENTIAL_TEST_IN_PROD_GROUP", "non-residential test login Cell cannot be admitted into a production group")
			}
		}
	}
	cellID := strings.TrimSpace(acc.ExtraString("cell_id"))
	if cellID == "" {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_ACCOUNT", "ToolGateway account is missing cell_id")
	}
	if strings.TrimSpace(acc.Credential("base_url")) == "" {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_ACCOUNT", "ToolGateway account is missing base_url")
	}
	hasPlain := strings.TrimSpace(acc.Credential("api_key")) != ""
	hasSealed := acc.Credential("cell_key_ciphertext") != "" && acc.Credential("api_key") == "" && len(acc.Credential("cell_target_digest")) == 64
	if !hasPlain && !hasSealed {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_ACCOUNT", "ToolGateway account is missing valid Cell credentials")
	}

	target := acc.TargetDigest()
	for otherID, otherDigest := range m.admissions {
		if otherID != accountID && otherDigest == target {
			return nil, infraerrors.Conflict("TOOL_GATEWAY_ADMISSION_CONFLICT", "Another ToolGateway account is already admitted for this target destination")
		}
	}
	prev, hadPrev := m.admissions[accountID]
	already := hadPrev && prev == target
	m.admissions[accountID] = target

	return &AdmissionReceipt{
		AccountID:       accountID,
		CellID:          cellID,
		Admitted:        true,
		AlreadyAdmitted: already,
		ConfirmedAt:     m.now().UTC().Format(time.RFC3339),
	}, nil
}

// SyncNodeBatch applies a validated batch in memory, enforcing subject_hash uniqueness,
// legacy sticky_only_* migration, and per-group sticky latch updates.
func (m *MemCellLedgerAdapter) SyncNodeBatch(_ context.Context, b *NodeSyncBatch, cipher SecretEncryptor) (*NodeSyncReceipt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()

	grp, ok := m.groups[b.TargetGroupID]
	if !ok {
		return nil, infraerrors.NotFound("GROUP_NOT_FOUND", "Group not found")
	}
	if grp.Platform != domain.PlatformAnthropic {
		return nil, infraerrors.BadRequest("INVALID_TOOL_GATEWAY_GROUP", "Anthropic group required")
	}
	isProdGroup := IsProductionGroup(grp.Name, grp.Description)
	for _, acc := range m.accounts {
		if slices.Contains(acc.GroupIDs, b.TargetGroupID) && !acc.IsToolGateway() {
			return nil, infraerrors.BadRequest("TOOL_GATEWAY_MIXED_GROUP_FORBIDDEN", "dedicated group required")
		}
	}

	res := &NodeSyncReceipt{
		NodeID: b.NodeID,
		Items:  make([]NodeSyncItemResult, len(b.Cells)),
	}
	order := make([]int, len(b.Cells))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return b.Cells[order[i]].CellID < b.Cells[order[j]].CellID })

	var affectedHashes []string
	for _, idx := range order {
		item, hashes, err := m.applySyncCellLocked(b, b.Cells[idx], cipher, isProdGroup, now)
		if err != nil {
			return nil, err
		}
		res.Items[idx] = item
		affectedHashes = append(affectedHashes, hashes...)
		switch item.Action {
		case "created":
			res.Created++
		case "updated":
			res.Updated++
		default:
			res.Skipped++
		}
	}
	if len(affectedHashes) > 0 {
		m.reconcileSubjectConflictsLocked(affectedHashes, res, now)
	}
	for _, item := range res.Items {
		if item.AccountID > 0 && !item.Stale {
			if acc := m.accounts[item.AccountID]; acc != nil {
				m.refreshAccountStickyLatchesLocked(acc, now)
			}
		}
	}
	return res, nil
}

func (m *MemCellLedgerAdapter) applySyncCellLocked(
	b *NodeSyncBatch,
	c NodeSyncCellInput,
	cipher SecretEncryptor,
	isProdGroup bool,
	now time.Time,
) (NodeSyncItemResult, []string, error) {
	out := NodeSyncItemResult{CellID: c.CellID}
	if b.SnapshotOnly {
		c.APIKey = ""
		c.FreshEmptyVolume = false
	}
	c.StickyOnlyEnterPercent, c.StickyOnlyExitPercent = InheritBatchStickyThresholds(
		c.StickyOnlyEnterPercent,
		c.StickyOnlyExitPercent,
		b.StickyOnlyEnterPercent,
		b.StickyOnlyExitPercent,
	)
	conflict := func() error {
		return infraerrors.Conflict("TOOL_GATEWAY_SYNC_CONFLICT", fmt.Sprintf("conflicting Cell identity for %s; reconcile before registration", c.CellID))
	}

	for _, acc := range m.accounts {
		if !acc.IsToolGateway() && acc.ExtraString("node_id") == b.NodeID && acc.ExtraString("cell_id") == c.CellID {
			return out, nil, conflict()
		}
	}

	targetOrigin := NormalizeSyncOrigin(b.IngressBaseURL)
	var matched []*CellAccount
	for _, acc := range m.accounts {
		if !acc.IsToolGateway() || acc.ExtraString("cell_id") != c.CellID {
			continue
		}
		if acc.ExtraString("node_id") == b.NodeID || NormalizeSyncOrigin(acc.Credential("base_url")) == targetOrigin {
			matched = append(matched, acc)
		}
	}
	sort.Slice(matched, func(i, j int) bool { return matched[i].ID < matched[j].ID })
	if len(matched) > 1 {
		return out, nil, conflict()
	}

	var existing *CellAccount
	var node, origin, digest string
	var sealed, sameOrigin, adminSchedulable, pausedOnExpiry bool
	if len(matched) == 1 {
		existing = matched[0]
		out.AccountID = existing.ID
		out.Name = existing.Name
		node = existing.ExtraString("node_id")
		origin = existing.Credential("base_url")
		sameOrigin = NormalizeSyncOrigin(origin) == targetOrigin
		adminSchedulable = existing.Schedulable
		digest = existing.Credential("cell_target_digest")
		_, sealed = existing.Credentials["cell_key_ciphertext"]
		out.KeySHA256 = existing.Credential("cell_key_sha256")
		if out.KeySHA256 == "" && existing.Credential("api_key") != "" {
			sum := sha256.Sum256([]byte(existing.Credential("api_key")))
			out.KeySHA256 = hex.EncodeToString(sum[:])
		}
		pausedOnExpiry = existing.AutoPauseOnExpired && existing.ExpiresAt != nil && !existing.ExpiresAt.After(now)
		if (node != "" && node != b.NodeID) || !sameOrigin {
			return out, nil, conflict()
		}
	}

	if c.APIKey == "" && (existing == nil || node == "") {
		out.AccountID = 0
		out.KeySHA256 = ""
		out.Action = "skipped_unregistered"
		return out, nil, nil
	}
	var activeExistingGroups []int64
	if existing != nil {
		for _, gid := range existing.GroupIDs {
			if _, active := m.groups[gid]; active && !slices.Contains(activeExistingGroups, gid) {
				activeExistingGroups = append(activeExistingGroups, gid)
			}
		}
		slices.Sort(activeExistingGroups)
	}
	bindTargetGroup := c.APIKey != "" && (existing == nil || (node == "" && len(activeExistingGroups) == 0))
	var effectiveGroups []int64
	if bindTargetGroup {
		effectiveGroups = []int64{b.TargetGroupID}
	} else {
		effectiveGroups = activeExistingGroups
	}

	extra := map[string]any{}
	if existing != nil && existing.Extra != nil {
		extra = cloneJSONMap(existing.Extra)
	}
	oldSubjectHash := NormalizeSubjectHash(strFromMap(extra, "subject_hash"))
	_, hasNodeSchedulable := extra["node_schedulable"]
	legacyReason := strFromMap(extra, "sync_reason")
	if existing != nil && !adminSchedulable && !hasNodeSchedulable && legacyReason != "" && legacyReason != "ready" && !pausedOnExpiry {
		extra["node_schedulable"] = false
		adminSchedulable = true
	}
	out.Schedulable = (existing == nil || adminSchedulable) && NodeSchedulable(extra)
	if isStaleSync(extra, c) {
		out.Stale = true
		out.Action = "skipped_stale"
		if c.Schedulable != nil {
			out.Action = "updated"
			out.Schedulable = *c.Schedulable
		}
		return out, nil, nil
	}
	out.GroupIDs = effectiveGroups

	// Migrate pre-upgrade unstamped node-synced sticky_only_* keys before applying patch.
	MigrateLegacyStickyExtra(extra)

	patch := c.Projection()
	if enabled, ok := patch["node_schedulable"].(bool); ok {
		out.Schedulable = (existing == nil || adminSchedulable) && enabled
	}
	if c.Schedulable != nil {
		out.Schedulable = *c.Schedulable
	}

	cred := map[string]any{}
	clearControl := !b.SnapshotOnly && (b.ControlBaseURL == "" || b.NodeControlToken == "")
	if b.ControlBaseURL != "" && b.NodeControlToken != "" {
		cred["control_base_url"] = b.ControlBaseURL
		cred["node_control_token"] = b.NodeControlToken
	}

	var targetDigest [32]byte
	var hasTargetDigest bool
	if c.APIKey != "" {
		if cipher == nil {
			return out, nil, errors.New("missing Cell credential encryption")
		}
		if existing == nil {
			origin = b.IngressBaseURL
		}
		targetHex := ComputeTargetDigestHex(origin, c.CellID, c.APIKey)
		targetDigest = ComputeTargetDigest(origin, c.CellID, c.APIKey)
		hasTargetDigest = true
		ksum := sha256.Sum256([]byte(c.APIKey))
		verifiedKeyHash := hex.EncodeToString(ksum[:])
		keyChanged := out.KeySHA256 != verifiedKeyHash
		if !sealed || targetHex != digest || keyChanged {
			encrypted, err := cipher.Encrypt(c.APIKey)
			if err != nil {
				return out, nil, errors.New("could not seal Cell credential")
			}
			out.KeySHA256 = verifiedKeyHash
			maps.Copy(cred, map[string]any{
				"cell_key_sha256":     verifiedKeyHash,
				"base_url":            origin,
				"cell_key_ciphertext": encrypted,
				"cell_target_digest":  targetHex,
			})
			out.CredentialUpdated = true
			if keyChanged {
				patch["route_auth_failed"] = false
				patch["route_auth_failed_at"] = nil
			}
		}
		maps.Copy(patch, map[string]any{"node_id": b.NodeID, "cell_id": c.CellID, "tool_gateway_mode": true})
	}

	if c.MaxScopes > 0 {
		patch["max_scopes"] = c.MaxScopes
	}
	if c.MaxMainSessions > 0 {
		patch["max_main_sessions"] = c.MaxMainSessions
	} else if c.MaxScopes > 0 || (!b.SnapshotOnly && c.APIKey != "") {
		delete(extra, "max_main_sessions")
	}

	configGen := ExtraInt64(extra, "config_generation")
	if c.ConfigGeneration > configGen {
		for _, key := range []string{EgressFingerprintExtraKey, EgressCorrelationExtraKey} {
			if _, present := patch[key]; !present {
				patch[key] = nil
			}
		}
	}
	binding := ExtraInt64(extra, "account_binding_generation")
	if c.AccountBindingGeneration > binding {
		for _, key := range []string{"quota_snapshot", "reset_credits", "upstream_health", "subject_hash", "subscription_type", "subscription_tier", "login_expires_at", "login_expires_supported", "identity_state", EgressFingerprintExtraKey, EgressCorrelationExtraKey} {
			if _, present := patch[key]; !present {
				patch[key] = nil
			}
		}
	} else {
		if c.AccountBindingGeneration < binding {
			for _, key := range []string{"account_binding_generation", "auth_mode", "quota_snapshot", "reset_credits", "upstream_health", "subject_hash", "subscription_type", "subscription_tier", "login_expires_at", "login_expires_supported", "identity_state", EgressFingerprintExtraKey, EgressCorrelationExtraKey} {
				delete(patch, key)
			}
		}
		hadQuotaSnap := patch["quota_snapshot"] != nil
		dropOlderSnapshots(extra, patch, false)
		if hadQuotaSnap && patch["quota_snapshot"] == nil && (c.SubscriptionTier == nil || NormalizeCellSubscriptionTier(*c.SubscriptionTier) == "") {
			delete(patch, SubscriptionTierExtraKey)
		}
	}

	effNonResTest := ExtraBool(extra, "non_residential_test")
	if v, ok := patch["non_residential_test"].(bool); ok {
		effNonResTest = v
	}
	effAuthMode := strFromMap(extra, "auth_mode")
	if v, ok := patch["auth_mode"].(string); ok {
		effAuthMode = v
	}
	if strings.EqualFold(strings.TrimSpace(effAuthMode), "login") {
		hasInterceptWarmup := false
		if existing != nil && existing.Credentials != nil {
			_, hasInterceptWarmup = existing.Credentials["intercept_warmup_requests"]
		}
		if !hasInterceptWarmup {
			cred["intercept_warmup_requests"] = true
		}
	}
	blockedNonResProd := false
	if effNonResTest && effAuthMode != "env" {
		if bindTargetGroup || (len(effectiveGroups) == 1 && effectiveGroups[0] == b.TargetGroupID) {
			blockedNonResProd = isProdGroup
		} else {
			for _, gid := range effectiveGroups {
				if g, ok := m.groups[gid]; ok && IsProductionGroup(g.Name, g.Description) {
					blockedNonResProd = true
					break
				}
			}
		}
	}
	if blockedNonResProd {
		patch["non_residential_test_blocked"] = true
		patch["node_reason"] = NonResidentialTestProdReason
		patch["sync_reason"] = NonResidentialTestProdReason
		adminSchedulable = false
		out.Schedulable = false
		out.Message = NonResidentialTestProdReason
	} else if ExtraBool(extra, "non_residential_test_blocked") {
		patch["non_residential_test_blocked"] = nil
	}

	effSubjectHash := oldSubjectHash
	if rawSubj, exists := patch["subject_hash"]; exists {
		if rawSubj == nil {
			effSubjectHash = ""
		} else if s, ok := rawSubj.(string); ok {
			effSubjectHash = NormalizeSubjectHash(s)
		}
	}
	if ExtraBool(extra, "duplicate_subject_conflict") && oldSubjectHash != effSubjectHash {
		patch["duplicate_subject_conflict"] = nil
		patch["duplicate_subject_conflict_reason"] = nil
		patch["duplicate_subject_conflict_at"] = nil
		if !pausedOnExpiry && !blockedNonResProd {
			adminSchedulable = true
		}
	}

	effConcurrency := EffectiveSyncedCellConcurrency(c.Concurrency, c.MaxScopes, c.MaxMainSessions)
	projConcurrency := effConcurrency
	if projConcurrency <= 0 && existing != nil {
		projConcurrency = existing.Concurrency
	}
	tr := mergeProjectionMapWithConcurrency(out.AccountID, extra, projConcurrency, patch, "nodeadm", c.OperationID, now)

	if existing == nil {
		m.nextAccountID++
		out.AccountID = m.nextAccountID
		out.Action = "created"
		out.Name = c.Name
		if tr != nil {
			tr.AccountID = out.AccountID
		}
		var initialNotes *string
		if c.Note != nil {
			if sanitized := SanitizeCellNote(*c.Note); sanitized != "" {
				initialNotes = &sanitized
			}
		}
		newAcc := &CellAccount{
			ID:          out.AccountID,
			Name:        out.Name,
			Notes:       initialNotes,
			Platform:    domain.PlatformAnthropic,
			Type:        AccountTypeAPIKey,
			Status:      StatusActive,
			Schedulable: !blockedNonResProd,
			Concurrency: max(1, effConcurrency),
			GroupIDs:    []int64{b.TargetGroupID},
			Credentials: cred,
			Extra:       extra,
		}
		m.accounts[out.AccountID] = newAcc
		if !blockedNonResProd && !b.SnapshotOnly && c.APIKey != "" && c.FreshEmptyVolume && hasTargetDigest {
			conflictAdmit := false
			for _, otherD := range m.admissions {
				if otherD == targetDigest {
					conflictAdmit = true
					break
				}
			}
			if !conflictAdmit {
				m.admissions[out.AccountID] = targetDigest
				out.Admitted = true
			}
		}
	} else {
		out.Action = "updated"
		if c.APIKey != "" {
			out.Name = c.Name
			existing.Name = c.Name
			if bindTargetGroup {
				existing.GroupIDs = []int64{b.TargetGroupID}
			}
		}
		if existing.Credentials == nil {
			existing.Credentials = make(map[string]any)
		}
		if out.CredentialUpdated {
			delete(existing.Credentials, "api_key")
		}
		if clearControl {
			delete(existing.Credentials, "control_base_url")
			delete(existing.Credentials, "node_control_token")
		}
		maps.Copy(existing.Credentials, cred)
		existing.Extra = extra
		if effConcurrency > 0 {
			existing.Concurrency = effConcurrency
		}
		existing.Schedulable = adminSchedulable
	}

	var hashes []string
	if oldSubjectHash != "" {
		hashes = append(hashes, oldSubjectHash)
	}
	if effSubjectHash != "" && effSubjectHash != oldSubjectHash {
		hashes = append(hashes, effSubjectHash)
	}
	return out, hashes, nil
}

func (m *MemCellLedgerAdapter) reconcileSubjectConflictsLocked(rawHashes []string, res *NodeSyncReceipt, now time.Time) {
	seen := make(map[string]struct{}, len(rawHashes))
	var hashes []string
	for _, raw := range rawHashes {
		h := NormalizeSubjectHash(raw)
		if h == "" {
			continue
		}
		if _, dup := seen[h]; !dup {
			seen[h] = struct{}{}
			hashes = append(hashes, h)
		}
	}
	sort.Strings(hashes)

	for _, hash := range hashes {
		var matched []*CellAccount
		for _, acc := range m.accounts {
			if !acc.IsToolGateway() {
				continue
			}
			authMode := strings.ToLower(strings.TrimSpace(acc.ExtraString("auth_mode")))
			if authMode == "env" {
				continue
			}
			if NormalizeSubjectHash(acc.ExtraString("subject_hash")) == hash {
				matched = append(matched, acc)
			}
		}
		sort.Slice(matched, func(i, j int) bool { return matched[i].ID < matched[j].ID })

		isNodeActive := func(a *CellAccount) bool {
			return a.Status == StatusActive &&
				NodeSchedulable(a.Extra) &&
				IdentityState(a.Extra) != "signed_out" &&
				!ExtraBool(a.Extra, "non_residential_test_blocked")
		}
		slotKey := func(a *CellAccount) string {
			nid, cid := strings.TrimSpace(a.ExtraString("node_id")), strings.TrimSpace(a.ExtraString("cell_id"))
			if nid == "" && cid == "" {
				return fmt.Sprintf("account:%d", a.ID)
			}
			return nid + "\x00" + cid
		}
		distinctSlots := func(list []*CellAccount) int {
			s := make(map[string]struct{}, len(list))
			for _, a := range list {
				s[slotKey(a)] = struct{}{}
			}
			return len(s)
		}

		var activeNow []*CellAccount
		for _, a := range matched {
			if isNodeActive(a) && a.Schedulable {
				activeNow = append(activeNow, a)
			}
		}

		if distinctSlots(activeNow) >= 2 {
			for _, a := range activeNow {
				patch := map[string]any{
					"duplicate_subject_conflict":        true,
					"duplicate_subject_conflict_reason": DuplicateSubjectReason,
					"duplicate_subject_conflict_at":     now.UTC().Format(time.RFC3339Nano),
				}
				_ = mergeProjectionMapWithConcurrency(a.ID, a.Extra, a.Concurrency, patch, "sub2api", "", now)
				a.Schedulable = false
				if res != nil {
					for i := range res.Items {
						if res.Items[i].AccountID == a.ID {
							res.Items[i].Schedulable = false
							res.Items[i].Message = DuplicateSubjectReason
						}
					}
				}
			}
			continue
		}

		for _, a := range matched {
			if ExtraBool(a.Extra, "duplicate_subject_conflict") && !isNodeActive(a) {
				clearConflictMarkers(a.ID, a.Extra, a.Concurrency, now)
			}
		}

		if len(activeNow) == 1 {
			sole := activeNow[0]
			if ExtraBool(sole.Extra, "duplicate_subject_conflict") {
				clearConflictMarkers(sole.ID, sole.Extra, sole.Concurrency, now)
			}
			continue
		}

		var recovery []*CellAccount
		for _, a := range matched {
			pausedOnExpiry := a.AutoPauseOnExpired && a.ExpiresAt != nil && !a.ExpiresAt.After(now)
			if ExtraBool(a.Extra, "duplicate_subject_conflict") && isNodeActive(a) && !pausedOnExpiry {
				recovery = append(recovery, a)
			}
		}
		if len(recovery) > 0 && distinctSlots(recovery) == 1 {
			for _, a := range recovery {
				clearConflictMarkers(a.ID, a.Extra, a.Concurrency, now)
				a.Schedulable = true
				if res != nil {
					for i := range res.Items {
						if res.Items[i].AccountID == a.ID {
							res.Items[i].Schedulable = true
							if res.Items[i].Message == DuplicateSubjectReason {
								res.Items[i].Message = ""
							}
						}
					}
				}
			}
		}
	}
}

func clearConflictMarkers(accountID int64, extra map[string]any, concurrency int, now time.Time) {
	_ = mergeProjectionMapWithConcurrency(accountID, extra, concurrency, map[string]any{
		"duplicate_subject_conflict":        nil,
		"duplicate_subject_conflict_reason": nil,
		"duplicate_subject_conflict_at":     nil,
	}, "sub2api", "", now)
}

// SetCellSchedulable transactionally updates schedulability for a ToolGateway Cell account,
// enforcing non_residential_test and duplicate active subject_hash gates on enable,
// and performing single-survivor partner auto-recovery on disable.
func (m *MemCellLedgerAdapter) SetCellSchedulable(_ context.Context, accountID int64, schedulable bool) (*CellAccount, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()

	acc, ok := m.accounts[accountID]
	if !ok {
		return nil, false, infraerrors.NotFound("ACCOUNT_NOT_FOUND", "Account not found")
	}
	if !acc.IsToolGateway() {
		return cloneCellAccount(acc), false, nil
	}

	hash := NormalizeSubjectHash(acc.ExtraString("subject_hash"))
	authMode := strings.ToLower(strings.TrimSpace(acc.ExtraString("auth_mode")))

	if schedulable {
		if ExtraBool(acc.Extra, "non_residential_test") && authMode != "env" {
			if ExtraBool(acc.Extra, "non_residential_test_blocked") {
				return nil, true, infraerrors.BadRequest("NON_RESIDENTIAL_TEST_IN_PROD_GROUP", "non-residential test login Cell cannot be scheduled in a production group")
			}
			for _, gid := range acc.GroupIDs {
				if g, exists := m.groups[gid]; exists && IsProductionGroup(g.Name, g.Description) {
					return nil, true, infraerrors.BadRequest("NON_RESIDENTIAL_TEST_IN_PROD_GROUP", "non-residential test login Cell cannot be scheduled in a production group")
				}
			}
		}
		if acc.Status == StatusActive && NodeSchedulable(acc.Extra) && authMode != "env" && IdentityState(acc.Extra) != "signed_out" && hash != "" {
			myNode := strings.TrimSpace(acc.ExtraString("node_id"))
			myCell := strings.TrimSpace(acc.ExtraString("cell_id"))
			for _, other := range m.accounts {
				if other.ID == acc.ID || !other.IsToolGateway() {
					continue
				}
				otherAuth := strings.ToLower(strings.TrimSpace(other.ExtraString("auth_mode")))
				if other.Status == StatusActive && other.Schedulable && NodeSchedulable(other.Extra) &&
					otherAuth != "env" && IdentityState(other.Extra) != "signed_out" &&
					!ExtraBool(other.Extra, "non_residential_test_blocked") &&
					NormalizeSubjectHash(other.ExtraString("subject_hash")) == hash &&
					(strings.TrimSpace(other.ExtraString("node_id")) != myNode || strings.TrimSpace(other.ExtraString("cell_id")) != myCell) {
					return nil, true, infraerrors.Conflict("DUPLICATE_SUBJECT_FINGERPRINT", "another active login Cell already uses this subject_hash")
				}
			}
		}
		if ExtraBool(acc.Extra, "duplicate_subject_conflict") {
			clearConflictMarkers(acc.ID, acc.Extra, acc.Concurrency, now)
		}
		acc.Schedulable = true
		return cloneCellAccount(acc), true, nil
	}

	// Disabling: clear conflict markers on this account, set schedulable=false,
	// and reconcile subject_hash so a sole surviving conflict-paused partner auto-recovers!
	if ExtraBool(acc.Extra, "duplicate_subject_conflict") {
		clearConflictMarkers(acc.ID, acc.Extra, acc.Concurrency, now)
	}
	acc.Schedulable = false
	if hash != "" {
		m.reconcileSubjectConflictsLocked([]string{hash}, nil, now)
	}
	return cloneCellAccount(acc), true, nil
}

// UpdateCellProjection serializes admin/gateway projection patches on an account.
func (m *MemCellLedgerAdapter) UpdateCellProjection(_ context.Context, expected *CellAccount, patch map[string]any, actor, operationID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.projectionErr != nil {
		return m.projectionErr
	}
	if expected == nil {
		return errors.New("expected account is required")
	}
	acc, ok := m.accounts[expected.ID]
	if !ok || !acc.IsToolGateway() {
		return infraerrors.NotFound("ACCOUNT_NOT_FOUND", "Account not found")
	}
	if acc.TargetFingerprint() != expected.TargetFingerprint() || (actor == "admin" &&
		(acc.Credential("control_base_url") != expected.Credential("control_base_url") ||
			acc.Credential("node_control_token") != expected.Credential("node_control_token") ||
			ExtraInt64(acc.Extra, "account_binding_generation") != ExtraInt64(expected.Extra, "account_binding_generation"))) {
		return infraerrors.Conflict("CELL_PROJECTION_CHANGED", "Cell projection changed while the action was in progress")
	}

	workingPatch := maps.Clone(patch)
	if actor == "admin" {
		if acc.ExtraString("route_auth_failed_at") != expected.ExtraString("route_auth_failed_at") {
			delete(workingPatch, "route_auth_failed")
			delete(workingPatch, "route_auth_failed_at")
		}
		dropOlderSnapshots(acc.Extra, workingPatch, false)
		GuardAdminProjectionPatch(acc.Extra, expected.Extra, workingPatch)
		if len(workingPatch) == 0 {
			return nil
		}
	}
	if acc.Extra == nil {
		acc.Extra = make(map[string]any)
	}
	now := m.now()
	_ = mergeProjectionMapWithConcurrency(acc.ID, acc.Extra, acc.Concurrency, workingPatch, actor, operationID, now)
	m.refreshAccountStickyLatchesLocked(acc, now)
	return nil
}

func mergeProjectionMapWithConcurrency(id int64, extra map[string]any, concurrency int, patch map[string]any, actor, operationID string, now time.Time) *memTransition {
	MigrateLegacyStickyExtra(extra)
	from, oldReason := LifecycleStateWithConcurrency(id, extra, concurrency, now)
	history, _ := extra["state_transitions"].([]any)
	if len(history) > 0 {
		var lastState, lastReason string
		switch last := history[len(history)-1].(type) {
		case *memTransition:
			lastState, lastReason = last.ToState, last.Reason
		case map[string]any:
			lastState, _ = last["to_state"].(string)
			lastReason, _ = last["reason"].(string)
		}
		if strings.Contains(lastState, "model_cooldown") {
			from, oldReason = lastState, lastReason
		}
	}
	for k, v := range patch {
		if v == nil {
			delete(extra, k)
		} else {
			extra[k] = v
		}
	}
	if quota, ok := extra["quota_snapshot"].(map[string]any); ok && quota != nil {
		if EvaluateIntrinsicStickyOnlyWithConcurrency(id, extra, concurrency, now.UTC()) {
			extra["sticky_only_active"] = true
		} else {
			delete(extra, "sticky_only_active")
		}
	} else {
		delete(extra, "sticky_only_active")
	}
	to, reason := LifecycleStateWithConcurrency(id, extra, concurrency, now)
	if from == to && oldReason == reason {
		return nil
	}
	t := &memTransition{
		AccountID:   id,
		BindingGen:  extra["account_binding_generation"],
		FromState:   from,
		ToState:     to,
		Reason:      reason,
		OperationID: SafeCode(operationID),
		Actor:       actor,
		At:          now.UTC(),
	}
	if len(history) >= 20 {
		history = history[len(history)-19:]
	}
	extra["state_transitions"] = append(history, t)
	return t
}

func strFromMap(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func isStaleSync(extra map[string]any, c NodeSyncCellInput) bool {
	hasBindingSnapshot := c.AuthMode != nil || c.SubscriptionType != nil || c.SubscriptionTier != nil || c.LoginExpiresAt != nil ||
		c.LoginExpiresSupported != nil || c.SubjectHash != nil || c.IdentityState != nil ||
		c.UpstreamHealth != nil || c.QuotaSnapshot != nil || c.ResetCredits != nil || c.ResetCreditsSummary != nil
	enabled, reason := c.NodeSchedulable, c.Reason
	if enabled == nil {
		enabled = c.Schedulable
	}
	if c.NodeReason != nil {
		reason = *c.NodeReason
	}
	curConfig := ExtraInt64(extra, "config_generation")
	curBinding := ExtraInt64(extra, "account_binding_generation")
	curRev := ExtraInt64(extra, "revision")
	stop := enabled != nil && !*enabled && (reason == "decommissioned" || reason == "retired" || (c.AccountBindingGeneration == 0 && !hasBindingSnapshot))
	return (c.ConfigGeneration > 0 && c.ConfigGeneration < curConfig) ||
		(!stop && (c.AccountBindingGeneration != 0 || hasBindingSnapshot) && c.AccountBindingGeneration < curBinding) ||
		((!stop || c.Revision != 0) && curRev > 0 && c.Revision <= curRev)
}

func dropOlderSnapshots(current, patch map[string]any, requireNewer bool) {
	for key, clock := range map[string]string{
		"upstream_health": "updated_at",
		"quota_snapshot":  "observed_at",
		"reset_credits":   "fetched_at",
	} {
		incoming, ok := patch[key]
		if !ok || incoming == nil {
			continue
		}
		currentMap, _ := current[key].(map[string]any)
		incomingMap, _ := incoming.(map[string]any)
		currentAt := parseRFC3339Time(currentMap[clock])
		incomingAt := parseRFC3339Time(incomingMap[clock])
		if (requireNewer && !incomingAt.After(currentAt)) || (!incomingAt.IsZero() && incomingAt.Before(currentAt)) {
			delete(patch, key)
		}
	}
}
