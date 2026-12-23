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
	Model                          string
	ToolResult                     bool
	ToolWait                       bool // Observed hold, rechecked under lock by Begin.
	PenetratesHardCooldown         bool // Set by Begin after validating an active Run.
	Continuation                   bool
	HistoryForkSeed                bool
	Key                            CellSessionKey
	Account                        int64
	Target                         [32]byte
	Fence                          string
	CountOnly                      bool
	New                            bool
	SideRequest                    bool                // A stateless request selected before a session binding exists.
	SubScope                       bool                // Bound sub-scope / toolless side request that must not clobber an active parent hold.
	CreatedHold                    bool                // Set by Begin when this POST created a brand-new tool_gateway_run_holds row.
	StickyPolicy                   *CellStickyPolicy   // Optional group-level Sticky-only policy resolved by GatewayService.
	PlatformSchedulingThreshold    int                 // Optional platform-level scheduling threshold (1..100).
	PlatformSchedulingThresholdSet bool                // True when Gateway already evaluated the platform threshold hook (even if 0).
	ClientEcosystem                CellClientEcosystem // Read-only inbound OS/surface signature extracted without mutating body.
}

type CellGroupMode int

const (
	CellGroupOrdinary CellGroupMode = iota
	CellGroupDedicated
	CellGroupMixed
)

// CellActivitySnapshot summarizes current active holds and recent (2h) distinct
// users for a single Cell account (zero PostgreSQL schema migrations).
type CellActivitySnapshot struct {
	ActiveHolds           int
	Recent2hDistinctUsers int
}
