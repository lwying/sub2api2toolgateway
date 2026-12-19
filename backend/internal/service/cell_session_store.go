package service

import (
	"context"

	"github.com/Wei-Shaw/sub2api/internal/cellgateway"
)

// Group and ID identify the route; User is the authenticated owner, never a client header.
type CellSessionKey struct {
	Group, User int64
	ID          string
}

var ErrCellSessionOwner = cellgateway.ErrCellSessionOwner

type CellWaiter interface {
	First(context.Context) (bool, error)
	Wait(context.Context) error
	Close()
}

// CellPost identifies the exact admitted POST. Fence protects a newer segment
// against late completion/cleanup from an older HTTP request.
type CellPost struct {
	Model                  string
	ToolResult             bool
	ToolWait               bool // Observed hold, rechecked under lock by Begin.
	PenetratesHardCooldown bool // Set by Begin after validating an active Run.
	Continuation           bool
	Key                    CellSessionKey
	Account                int64
	Target                 [32]byte
	Fence                  string
	CountOnly              bool
	New                    bool
	SideRequest            bool                // A stateless request selected before a session binding exists.
	SubScope               bool                // Bound sub-scope / toolless side request that must not clobber an active parent hold.
	CreatedHold            bool                // Set by Begin when this POST created a brand-new tool_gateway_run_holds row.
	StickyPolicy           *CellStickyPolicy   // Optional group-level Sticky-only policy resolved by GatewayService.
	ClientEcosystem        CellClientEcosystem // Read-only inbound OS/surface signature extracted without mutating body.
}

func (p CellPost) canCheckCooldownException() bool {
	return !p.New && !p.CountOnly && p.ToolResult
}

type CellGroupMode int

const (
	CellGroupOrdinary CellGroupMode = iota
	CellGroupDedicated
	CellGroupMixed
)

type CellPinStore interface {
	Admitted(context.Context, int64, [32]byte) (bool, error)
	Begin(context.Context, *CellPost, bool) error
	Accept(context.Context, CellPost) error
	Finish(context.Context, CellPost, bool) error
	ToolWait(context.Context, CellPost) error
	Retain(context.Context, CellPost) error
	Join(ctx context.Context, groupID int64, capacity int) (CellWaiter, error)
	Wake(context.Context, int64) error
	Lookup(context.Context, CellSessionKey) (int64, error)
	GroupMode(context.Context, int64, string) (CellGroupMode, error)
	CellIDs(context.Context, int64) ([]int64, error)
	Prune(context.Context) error
}

// CellTenantAffinityStore is an optional extension of CellPinStore that returns
// preferred Cell account IDs for (group_id, user_id) based on active
// tool_gateway_run_holds and recent unexpired tool_gateway_session_bindings
// (zero PostgreSQL schema migrations).
type CellTenantAffinityStore interface {
	TenantAffinityCells(ctx context.Context, groupID, userID int64) ([]int64, error)
}

// CellActivitySnapshot summarizes current active holds and recent (2h) distinct
// users for a single Cell account (zero PostgreSQL schema migrations).
type CellActivitySnapshot struct {
	ActiveHolds           int
	Recent2hDistinctUsers int
}

// CellActivityStore is an optional extension of CellPinStore that aggregates
// active tool_gateway_run_holds and recent 2h distinct users from
// tool_gateway_session_bindings for candidate Cell accounts.
type CellActivityStore interface {
	CellActivitySnapshots(ctx context.Context, groupID int64, accountIDs []int64) (map[int64]CellActivitySnapshot, error)
}
